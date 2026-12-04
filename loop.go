package gobworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Deps are what a Loop runs on.
type Deps[M Message] struct {
	// Service names the service in items, logs and telemetry.
	Service string
	// Options fill the zero fields of the registries' job kinds; zero fields take the library defaults.
	Options Options
	// Config names the queues and the registries that handle them.
	Config Config[M]
	// OpenQueue opens a queue Config names. New calls it once per queue; the context has a CallTimeout
	// deadline and ends when OpenQueue returns.
	OpenQueue func(ctx context.Context, name string) (Queue, error)
	// Store keeps the job items.
	Store Store[M]
	// Codec reads queue bodies and writes the messages the loop sends.
	Codec Codec[M]
	// RunCodec is needed when a registry lists periods.
	RunCodec RunCodec[M]
	// IDs is needed when a registry has long scheduled tasks.
	IDs IDs
	// Dispatcher sends the units of long scheduled tasks. When nil, each unit goes to the queue Config
	// names for its kind, and New rejects a unit kind that no queue handles.
	Dispatcher Dispatcher[M]
	// Protector may be nil: then nothing is protected. It protects while any job runs.
	Protector Protector
	// Clock is the system clock when nil. Workers call it concurrently.
	Clock Clock
	// Logger is slog.Default() when nil.
	Logger *slog.Logger
	// Rand is math/rand/v2's Float64 when nil. Workers call it concurrently.
	Rand func() float64
	// TracerProvider is the global one when nil.
	TracerProvider trace.TracerProvider
	// MeterProvider is the global one when nil.
	MeterProvider metric.MeterProvider
}

// Loop receives messages from the queues its Config names and handles them.
type Loop[M Message] struct {
	service     string
	lanes       []*lane[M]
	store       Store[M]
	codec       Codec[M]
	protector   Protector
	clock       Clock
	logger      *slog.Logger
	rand        func() float64
	opts        Options
	names       names
	tracer      trace.Tracer
	discarded   metric.Int64Counter
	redelivered metric.Int64Counter

	protection protection[M]
}

// protection is shared by the workers. Each running job that asks for protection holds a deadline,
// its start plus Spec.Protect, and the process stays protected until the latest of them.
type protection[M Message] struct {
	mu    sync.Mutex
	holds map[*jobRun[M]]time.Time
	// until is the end of the protection last set, zero when unprotected. It stays set when
	// unprotecting failed, so a worker unprotects again before its next receive.
	until time.Time
}

const instrumentationName = "github.com/sasaron/gobworker"

// names are the metric and span attribute names under the configured prefix.
type names struct {
	discarded, redelivered, service, queue, eventType, receiveCount, outcome string
	jobKind, jobID, jobStatus, leaseExpired, overdue                         string
}

func newNames(prefix string) names {
	return names{
		discarded:    prefix + ".worker.discarded",
		redelivered:  prefix + ".worker.redelivered",
		service:      prefix + ".worker.service",
		queue:        prefix + ".worker.queue",
		eventType:    prefix + ".worker.event_type",
		receiveCount: prefix + ".worker.receive_count",
		outcome:      prefix + ".worker.outcome",
		jobKind:      prefix + ".job.kind",
		jobID:        prefix + ".job.id",
		jobStatus:    prefix + ".job.status",
		leaseExpired: prefix + ".job.lease_expired",
		overdue:      prefix + ".job.overdue",
	}
}

// New opens every configured queue and checks the job kinds of each, including the trigger kinds
// of scheduled tasks, against that queue's and the protector's limits. It refuses to start if any
// queue can't be opened, and names every such queue in its error.
func New[M Message](ctx context.Context, d Deps[M]) (*Loop[M], error) {
	if d.Service == "" || d.OpenQueue == nil || d.Store == nil || d.Codec == nil {
		return nil, errors.New("gobworker: missing dependencies")
	}
	clock, logger := orClock(d.Clock), orLogger(d.Logger)
	opts := d.Options.WithDefaults()
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if err := d.Config.Validate(); err != nil {
		return nil, err
	}
	n := newNames(opts.Prefix)
	mp := d.MeterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	tp := d.TracerProvider
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	meter := mp.Meter(instrumentationName)
	discarded, err := meter.Int64Counter(n.discarded,
		metric.WithUnit("{message}"),
		metric.WithDescription("Messages deleted because their content was invalid"))
	if err != nil {
		return nil, err
	}
	redelivered, err := meter.Int64Counter(n.redelivered,
		metric.WithUnit("{message}"),
		metric.WithDescription("Messages handled and deleted on their second or later receive"))
	if err != nil {
		return nil, err
	}
	r := d.Rand
	if r == nil {
		r = rand.Float64
	}
	var protect ProtectLimits
	if d.Protector != nil {
		protect = d.Protector.Limits()
	}
	routes, jobKinds, err := d.Config.routes(opts)
	if err != nil {
		return nil, err
	}
	if d.Dispatcher == nil {
		if err := checkUnitKinds(d.Config, jobKinds); err != nil {
			return nil, err
		}
	}
	queues, err := openQueues(ctx, d, opts.CallTimeout)
	if err != nil {
		return nil, err
	}
	dispatch := loopDispatcher(d, routes, queues)
	lanes := make([]*lane[M], 0, len(d.Config.Queues))
	for i, qc := range d.Config.Queues {
		ln, err := newLane(d, qc, queues[i], dispatch, opts, protect, logger)
		if err != nil {
			return nil, err
		}
		lanes = append(lanes, ln)
	}
	return &Loop[M]{
		service:     d.Service,
		lanes:       lanes,
		store:       d.Store,
		codec:       d.Codec,
		protector:   d.Protector,
		protection:  protection[M]{holds: map[*jobRun[M]]time.Time{}},
		clock:       clock,
		logger:      logger,
		rand:        r,
		opts:        opts,
		names:       n,
		tracer:      tp.Tracer(instrumentationName),
		discarded:   discarded,
		redelivered: redelivered,
	}, nil
}

// openQueues tries every queue so that one deploy reports all the missing ones, not just the first.
func openQueues[M Message](ctx context.Context, d Deps[M], timeout time.Duration) ([]Queue, error) {
	queues := make([]Queue, len(d.Config.Queues))
	var parts []string
	var errs []any
	for i, qc := range d.Config.Queues {
		q, err := openQueue(ctx, d, qc.Name, timeout)
		if err != nil {
			parts = append(parts, "queue "+strings.ReplaceAll(qc.Name, "%", "%%")+": %w")
			errs = append(errs, err)
			continue
		}
		queues[i] = q
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("gobworker: stopped while opening queues: %w", err)
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("gobworker: can't open "+strings.Join(parts, "; "), errs...)
	}
	return queues, nil
}

func openQueue[M Message](ctx context.Context, d Deps[M], name string, timeout time.Duration) (Queue, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	q, err := d.OpenQueue(ctx, name)
	if err == nil && q == nil {
		err = errors.New("OpenQueue returned no queue")
	}
	return q, err
}

// loopDispatcher is Deps.Dispatcher, or one that sends to the queues New opened.
func loopDispatcher[M Message](d Deps[M], routes map[string]string, queues []Queue) Dispatcher[M] {
	if d.Dispatcher != nil {
		return d.Dispatcher
	}
	byName := make(map[string]Sender, len(queues))
	for i, qc := range d.Config.Queues {
		byName[qc.Name] = queues[i]
	}
	open := func(_ context.Context, name string) (Sender, error) { return byName[name], nil }
	return newQueueDispatcher(d.Service, d.Codec, open, routes)
}

// checkUnitKinds is for the default dispatcher only: a caller's dispatcher may route a kind elsewhere.
func checkUnitKinds[M Message](c Config[M], jobKinds map[string]string) error {
	for _, qc := range c.Queues {
		for _, r := range qc.Registries {
			for _, name := range slices.Sorted(maps.Keys(r.scheduledJobs)) {
				if kind := r.scheduledJobs[name].Kind; jobKinds[kind] == "" {
					return fmt.Errorf("gobworker: schedule %s sends units of job kind %s, which no queue handles", name, kind)
				}
			}
		}
	}
	return nil
}

func newLane[M Message](d Deps[M], qc QueueConfig[M], q Queue, dispatch Dispatcher[M], opts Options, protect ProtectLimits, logger *slog.Logger) (*lane[M], error) {
	jobs, err := laneJobs(qc, dispatch, opts, d.Service, d.RunCodec, d.IDs, logger)
	if err != nil {
		return nil, err
	}
	limits := q.Limits()
	if err := checkLoopLimits(opts, limits); err != nil {
		return nil, fmt.Errorf("gobworker: queue %s: %w", qc.Name, err)
	}
	for kind, s := range jobs {
		if err := checkLimits(s, limits); err != nil {
			return nil, fmt.Errorf("gobworker: queue %s: job kind %s: %w", qc.Name, kind, err)
		}
		if err := checkProtect(s, d.Protector != nil, protect); err != nil {
			return nil, fmt.Errorf("gobworker: queue %s: job kind %s: %w", qc.Name, kind, err)
		}
	}
	return &lane[M]{name: qc.Name, queue: q, limits: limits, registries: qc.Registries, jobs: jobs, concurrency: max(qc.Concurrency, 1)}, nil
}

func checkLimits[M Message](s Spec[M], l QueueLimits) error {
	if l.MaxVisibility > 0 && s.Lease > l.MaxVisibility {
		return fmt.Errorf("lease %v is longer than the queue's maximum visibility %v", s.Lease, l.MaxVisibility)
	}
	if l.MaxDelay > 0 {
		for _, b := range s.Backoff {
			if b > l.MaxDelay {
				return fmt.Errorf("backoff %v is longer than the queue's maximum delay %v", b, l.MaxDelay)
			}
		}
	}
	return nil
}

func checkLoopLimits(o Options, l QueueLimits) error {
	if l.MaxReceiveWait > 0 && o.ReceiveWait > l.MaxReceiveWait {
		return fmt.Errorf("receive wait %v is longer than the queue's maximum %v", o.ReceiveWait, l.MaxReceiveWait)
	}
	if l.MaxVisibility > 0 && o.RedeliveryMax > l.MaxVisibility {
		return fmt.Errorf("redelivery max %v is longer than the queue's maximum visibility %v", o.RedeliveryMax, l.MaxVisibility)
	}
	return nil
}

func checkProtect[M Message](s Spec[M], hasProtector bool, l ProtectLimits) error {
	if !hasProtector || s.Protect == 0 {
		return nil
	}
	if (l.Min > 0 && s.Protect < l.Min) || (l.Max > 0 && s.Protect > l.Max) {
		return fmt.Errorf("protection %v is outside the protector's %v to %v", s.Protect, l.Min, l.Max)
	}
	return nil
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func orClock(c Clock) Clock {
	if c == nil {
		return systemClock{}
	}
	return c
}

func orLogger(l *slog.Logger) *slog.Logger {
	if l == nil {
		return slog.Default()
	}
	return l
}

// Run receives until ctx is canceled. Each queue has as many workers as its concurrency, and each
// worker receives one message and handles it to the end before it receives again, so a queue full
// of long jobs does not hold up the others. A job running when ctx is canceled gets the stop signal,
// and a subscriber keeps an uncanceled context; Run returns after every handler returns, with no
// time limit.
func (l *Loop[M]) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, ln := range l.lanes {
		for range ln.concurrency {
			wg.Go(func() { l.work(ctx, ln) })
		}
	}
	wg.Wait()
	return nil
}

func (l *Loop[M]) work(ctx context.Context, ln *lane[M]) {
	for ctx.Err() == nil {
		l.unprotect(ctx)
		err := l.safeOnce(ctx, ln)
		if err == nil || ctx.Err() != nil {
			continue
		}
		l.logger.ErrorContext(ctx, "can't receive from the queue", "queue", ln.name, "error", err)
		l.wait(ctx, l.opts.ReceiveRetry)
	}
}

// safeOnce keeps a panic outside the handler, as in a codec or a driver, from ending the process
// and with it every other worker's job. The message is left to redelivery.
func (l *Loop[M]) safeOnce(ctx context.Context, ln *lane[M]) (err error) {
	defer func() {
		if p := recover(); p != nil {
			l.logger.ErrorContext(ctx, "worker panicked", "queue", ln.name, "cause_type", fmt.Sprintf("%T", p), "stack", string(debug.Stack()))
			err = nil
		}
	}()
	return l.once(ctx, ln)
}

func (l *Loop[M]) wait(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	select {
	case <-ctx.Done():
		t.Stop()
	case <-t.C:
	}
}

// Once waits up to Options.ReceiveWait for one message and handles it to the end, as one turn of a
// Run worker does. It reads a loop of one queue only, since it can't tell which queue to wait on.
// It returns only an error from receiving; how the message ended is in the logs and telemetry. Use
// it to step a loop in tests, or to handle a fixed number of messages from a one-off task. Do not call
// it concurrently with Run or with another Once on the same Loop.
func (l *Loop[M]) Once(ctx context.Context) error {
	if len(l.lanes) > 1 {
		return errors.New("gobworker: Once reads one queue, and the loop has several")
	}
	l.unprotect(ctx)
	return l.once(ctx, l.lanes[0])
}

func (l *Loop[M]) once(ctx context.Context, ln *lane[M]) error {
	rctx, cancel := context.WithTimeout(ctx, l.opts.ReceiveWait+l.opts.CallTimeout)
	defer cancel()
	r, ok, err := ln.queue.Receive(rctx, l.opts.ReceiveWait)
	if err != nil {
		return err
	}
	if ok {
		l.handle(ctx, ln, r)
	}
	return nil
}

// delivery is one received message and how it ends: ack (delete), requeue (send again and delete),
// retry (extend visibility and keep), or keep (leave as is).
type delivery[M Message] struct {
	l      *Loop[M]
	ln     *lane[M]
	r      Received
	logger *slog.Logger
	span   trace.Span
	// typ is the decoded type, empty when unread.
	typ string
}

// ack deletes even after the stop signal; an undeleted message comes back and uses up a receive.
func (d *delivery[M]) ack(ctx context.Context) {
	d.span.SetAttributes(attribute.String(d.l.names.outcome, "ack"))
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.l.opts.CallTimeout)
	defer cancel()
	if err := d.ln.queue.Delete(dctx, d.r); err != nil {
		d.logger.WarnContext(ctx, "can't delete the message", "error", err)
		return
	}
	if d.r.ReceiveCount >= 2 && d.typ != "" {
		d.l.redelivered.Add(ctx, 1, metric.WithAttributes(attribute.String(d.l.names.service, d.l.service), attribute.String(d.l.names.eventType, d.typ)))
	}
}

func (d *delivery[M]) requeue(ctx context.Context, delay time.Duration) {
	d.span.SetAttributes(attribute.String(d.l.names.outcome, "requeue"))
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.l.opts.CallTimeout)
	defer cancel()
	if err := d.ln.queue.Requeue(dctx, d.r, d.ln.clampDelay(delay)); err != nil {
		d.logger.WarnContext(ctx, "can't requeue the message; waiting for redelivery", "error", err)
	}
}

// keep leaves the visibility as is. Only a code fix lets it through, so it comes back after the
// visibility timeout and moves to the dead-letter queue at the maximum receive count.
func (d *delivery[M]) keep(ctx context.Context, why string, args ...any) {
	d.span.SetAttributes(attribute.String(d.l.names.outcome, "keep"))
	attrs := append([]any{"reason", why}, args...)
	d.logger.WarnContext(ctx, "waiting for redelivery", attrs...)
}

// retry is for a failure that waiting can fix: it extends the visibility by the receive count. If
// that fails, the current visibility stands.
func (d *delivery[M]) retry(ctx context.Context, why string, args ...any) {
	d.span.SetAttributes(attribute.String(d.l.names.outcome, "retry"))
	v := redeliveryVisibility(d.l.opts.RedeliveryBase, d.l.opts.RedeliveryMax, d.r.ReceiveCount)
	attrs := append([]any{"reason", why, "visibility", v}, args...)
	d.logger.WarnContext(ctx, "extending visibility; waiting for redelivery", attrs...)
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.l.opts.CallTimeout)
	defer cancel()
	if err := d.ln.queue.ChangeVisibility(dctx, d.r, v); err != nil {
		d.logger.WarnContext(ctx, "can't extend visibility", "error", err)
	}
}

func redeliveryVisibility(base, maxVisibility time.Duration, receiveCount int) time.Duration {
	d := base
	for i := 1; i < receiveCount && d < maxVisibility; i++ {
		d *= 2
	}
	return min(d, maxVisibility)
}

func (d *delivery[M]) extend(ctx context.Context, leaseUntil time.Time) {
	remaining := leaseUntil.Sub(d.l.clock.Now())
	if remaining <= 0 {
		return
	}
	dctx, cancel := context.WithTimeout(ctx, d.l.opts.CallTimeout)
	defer cancel()
	if err := d.ln.queue.ChangeVisibility(dctx, d.r, remaining); err != nil {
		d.logger.WarnContext(ctx, "can't extend visibility", "error", err)
	}
}

func (ln *lane[M]) clampDelay(d time.Duration) time.Duration {
	if ln.limits.MaxDelay > 0 {
		return min(d, ln.limits.MaxDelay)
	}
	return d
}

// The decode error is not logged: it quotes the unread values.
func (l *Loop[M]) handle(ctx context.Context, ln *lane[M], r Received) {
	ctx, span := l.tracer.Start(ctx, "worker.handle", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String(l.names.service, l.service), attribute.String(l.names.queue, ln.name), attribute.Int(l.names.receiveCount, r.ReceiveCount)))
	defer span.End()
	d := &delivery[M]{l: l, ln: ln, r: r, span: span, logger: l.logger.With("queue", ln.name, "message_id", r.ID, "receive_count", r.ReceiveCount)}
	env, err := l.codec.Decode(r.Body)
	d.describe(env)
	switch {
	case errors.Is(err, ErrInvalid):
		d.discard(ctx, err)
		return
	case err != nil:
		d.keep(ctx, "unreadable message")
		return
	}
	if env.Kind == JobEnvelope {
		if err := checkRef(env.Job.JobRef()); err != nil {
			d.discard(ctx, err)
			return
		}
	}
	switch env.Kind {
	case DropEnvelope:
		d.ack(ctx)
	case JobEnvelope:
		l.handleJob(ctx, d, env.Job)
	case EventEnvelope:
		l.handleEvent(ctx, d, env)
	default:
		d.keep(ctx, "unknown envelope kind")
	}
}

// discard deletes a message that retrying can't fix, and counts it.
func (d *delivery[M]) discard(ctx context.Context, err error) {
	d.logger.ErrorContext(ctx, "discarded an invalid message", "error", err)
	d.l.discarded.Add(ctx, 1, metric.WithAttributes(attribute.String(d.l.names.service, d.l.service), attribute.String(d.l.names.eventType, d.typ)))
	d.ack(ctx)
}

func (d *delivery[M]) describe(env Envelope[M]) {
	if env.ID != "" || env.Type != "" {
		d.logger = d.logger.With("event_id", env.ID, "event_type", env.Type)
	}
	if len(env.Log) > 0 {
		args := make([]any, len(env.Log))
		for i, a := range env.Log {
			args[i] = a
		}
		d.logger = d.logger.With(args...)
	}
	if env.Type != "" {
		d.typ = env.Type
		d.span.SetAttributes(attribute.String(d.l.names.eventType, env.Type))
	}
	d.span.SetAttributes(env.Attributes...)
}

func (l *Loop[M]) handleEvent(ctx context.Context, d *delivery[M], env Envelope[M]) {
	fn, ok := d.ln.subscriber(env.Key)
	if !ok {
		d.keep(ctx, "no subscriber")
		return
	}
	// Like a job handler, a subscriber finishes the message it has on the stop signal.
	sctx := context.WithoutCancel(ctx)
	var res Result
	err := l.invoke(sctx, d.logger, func() (err error) {
		res, err = fn(sctx, env.Value)
		return err
	})
	d.settle(ctx, res, err)
}

func (d *delivery[M]) settle(ctx context.Context, res Result, err error) {
	switch {
	case errors.Is(err, ErrUnreadable):
		d.keep(ctx, "unreadable body")
	case err != nil:
		d.retry(ctx, "event handling failed", "error", err)
	case res.RequeueAfter > 0:
		d.requeue(ctx, res.RequeueAfter)
	default:
		d.ack(ctx)
	}
}

func (l *Loop[M]) handleJob(ctx context.Context, d *delivery[M], m M) {
	ref := m.JobRef()
	d.logger = d.logger.With("job_id", ref.ID, "kind", ref.Kind)
	d.span.SetAttributes(append(l.jobAttrs(ref), l.codec.Attributes(m)...)...)
	spec, ok := d.ln.jobs[ref.Kind]
	if !ok {
		d.keep(ctx, "no handler for the kind")
		return
	}
	it, ok := l.claim(ctx, d, m, spec)
	if !ok {
		return
	}
	l.run(ctx, d, spec, it)
}

// claim takes the item. When it can't, it settles the message and returns false.
func (l *Loop[M]) claim(ctx context.Context, d *delivery[M], m M, spec Spec[M]) (Item[M], bool) {
	lease := spec.Lease
	now := l.clock.Now()
	tctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	it, err := l.store.Take(tctx, l.service, m, lease, now)
	cancel()
	if err == nil {
		return it, true
	}
	if !errors.Is(err, ErrExists) {
		d.retry(ctx, "can't write the job item", "error", err)
		return Item[M]{}, false
	}
	ref := m.JobRef()
	gctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	it, err = l.store.Get(gctx, ref.Partition, ref.ID)
	cancel()
	if err != nil {
		d.retry(ctx, "can't read the job item", "error", err)
		return Item[M]{}, false
	}
	if it.Status.Terminal() {
		d.ack(ctx)
		return it, false
	}
	if !it.LeaseUntil.Before(now) {
		// Another worker holds it. At the lease's last instant a zero delay would come straight back.
		d.requeue(ctx, max(it.LeaseUntil.Sub(now), time.Second))
		return it, false
	}
	if it.Status == StatusRunning || it.Status == StatusFinalizing {
		return l.retake(ctx, d, it, spec.MaxErrors, lease, now)
	}
	cctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	err = l.store.CancelExpired(cctx, it.Claim(), now)
	cancel()
	if err != nil {
		d.retry(ctx, "can't finish the cancellation", "error", err)
		return it, false
	}
	d.ack(ctx)
	return it, false
}

func (l *Loop[M]) retake(ctx context.Context, d *delivery[M], seen Item[M], maxErrors int, lease time.Duration, now time.Time) (Item[M], bool) {
	// No release and no failure on this attempt: the worker was killed or the handler stopped between steps.
	countFailure := seen.ReleasedAttempt != seen.Attempt && seen.FailureAttempt != seen.Attempt
	rctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	it, err := l.store.Retake(rctx, seen, countFailure, maxErrors, lease, now)
	cancel()
	if err != nil {
		d.retry(ctx, "can't take the job item over", "error", err)
		return it, false
	}
	if countFailure {
		// The job span is sent only when the handler returns, which a job that keeps dying never does.
		l.markJob(ctx, "worker.job.lease_expired", l.names.leaseExpired, seen.Message)
	}
	if it.Status.Terminal() {
		d.terminated(it.Status)
		d.logger.WarnContext(ctx, "failures reached the limit", "failures", it.Failures, "partition", seen.Message.JobRef().Partition)
		d.ack(ctx)
		return it, false
	}
	return it, true
}

// jobRun is the state while a handler runs. Only its worker's goroutine touches it.
type jobRun[M Message] struct {
	l     *Loop[M]
	d     *delivery[M]
	spec  Spec[M]
	claim Claim
	// extending false leaves the message to redelivery.
	extending bool
	// deleted means a tick saw a terminal item and deleted the message.
	deleted  bool
	stopping bool
	// overdueAt is when a still-running job starts to be reported on each heartbeat.
	overdueAt time.Time
}

func (l *Loop[M]) run(ctx context.Context, d *delivery[M], spec Spec[M], it Item[M]) {
	d.logger = d.logger.With("attempt", it.Attempt)
	jr := &jobRun[M]{l: l, d: d, spec: spec, claim: it.Claim(), extending: true, overdueAt: it.CreatedAt.Add(spec.Timeout)}
	hctx := l.codec.Context(context.WithoutCancel(ctx), it.Message)
	d.extend(hctx, it.LeaseUntil)
	l.protect(hctx, jr)

	stop := make(chan struct{})
	task := NewTask(it, spec.Lease, l.store, stop, l.clock)
	task.LastAttempt = it.Failures+1 >= spec.MaxErrors
	done := make(chan error, 1)
	go func() {
		done <- l.invoke(hctx, d.logger, func() error { return spec.Handler(hctx, task) })
	}()

	sig := ctx.Done()
	tick := time.NewTicker(l.opts.Heartbeat)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			jr.finish(hctx, err)
			return
		case <-sig:
			sig = nil
			jr.stopping = true
			close(stop)
		case <-tick.C:
			jr.tick(hctx)
		}
	}
}

func (jr *jobRun[M]) tick(ctx context.Context) {
	if !jr.extending {
		return
	}
	gctx, cancel := context.WithTimeout(ctx, jr.l.opts.CallTimeout)
	cur, err := jr.l.store.Get(gctx, jr.claim.Partition, jr.claim.JobID)
	cancel()
	if err != nil {
		jr.d.logger.WarnContext(ctx, "can't read the job item", "error", err)
		return
	}
	switch {
	case cur.Status.Terminal():
		if cur.Attempt == jr.claim.Attempt {
			jr.d.terminated(cur.Status)
		}
		jr.d.ack(ctx)
		jr.deleted, jr.extending = true, false
	case cur.Attempt != jr.claim.Attempt:
		jr.d.logger.WarnContext(ctx, "another worker took the job over", "current_attempt", cur.Attempt)
		jr.extending = false
	case cur.LeaseUntil.Before(jr.l.clock.Now()):
		jr.d.logger.ErrorContext(ctx, "lease expired and is not extended; stopping visibility extension")
		jr.extending = false
		jr.l.release(ctx, jr)
	default:
		jr.d.extend(ctx, cur.LeaseUntil)
		jr.overdue(ctx, cur)
		// Not after the stop signal.
		if !jr.stopping {
			jr.l.protect(ctx, jr)
		}
	}
}

// overdue reports a job still running past its timeout with a short span; the job span is sent
// only when the handler returns.
func (jr *jobRun[M]) overdue(ctx context.Context, cur Item[M]) {
	if cur.Status != StatusRunning || jr.l.clock.Now().Before(jr.overdueAt) {
		return
	}
	jr.l.markJob(ctx, "worker.job.overdue", jr.l.names.overdue, cur.Message)
	jr.d.logger.ErrorContext(ctx, "job still running past its timeout", "created_at", cur.CreatedAt)
}

func (jr *jobRun[M]) finish(ctx context.Context, err error) {
	defer jr.l.release(ctx, jr)
	if jr.deleted {
		return
	}
	switch {
	case err == nil:
		jr.finished(ctx)
	case errors.Is(err, ErrReleased):
		jr.released(ctx)
	default:
		jr.failed(ctx, err)
	}
}

func (jr *jobRun[M]) finished(ctx context.Context) {
	gctx, cancel := context.WithTimeout(ctx, jr.l.opts.CallTimeout)
	cur, err := jr.l.store.Get(gctx, jr.claim.Partition, jr.claim.JobID)
	cancel()
	if err != nil {
		jr.d.retry(ctx, "can't read the job item", "error", err)
		return
	}
	if !cur.Status.Terminal() {
		jr.d.keep(ctx, "handler returned without a terminal item", "status", cur.Status)
		return
	}
	jr.d.terminated(cur.Status)
	jr.d.ack(ctx)
}

func (jr *jobRun[M]) released(ctx context.Context) {
	rctx, cancel := context.WithTimeout(ctx, jr.l.opts.CallTimeout)
	err := jr.l.store.Release(rctx, jr.claim, jr.l.clock.Now())
	cancel()
	if err != nil {
		jr.d.retry(ctx, "can't write the release", "error", err)
		return
	}
	jr.d.logger.InfoContext(ctx, "released the job on stop signal")
	jr.d.requeue(ctx, 0)
}

func (jr *jobRun[M]) failed(ctx context.Context, cause error) {
	fctx, cancel := context.WithTimeout(ctx, jr.l.opts.CallTimeout)
	cur, err := jr.l.store.Fail(fctx, jr.claim, cause.Error(), IsPermanent(cause), jr.spec.MaxErrors, jr.l.clock.Now())
	cancel()
	if err != nil {
		jr.d.retry(ctx, "can't write the failure", "error", err, "cause", cause)
		return
	}
	jr.d.logger.WarnContext(ctx, "job handler failed", "failures", cur.Failures, "error", cause)
	switch {
	case cur.Status.Terminal():
		jr.d.terminated(cur.Status)
		jr.d.ack(ctx)
	case cur.Status == StatusCanceling:
		// A delay would leave it canceling for that long.
		jr.d.requeue(ctx, 0)
	default:
		jr.d.requeue(ctx, jr.l.backoff(jr.spec, cur.Failures))
	}
}

// terminated puts the status on the span when this try ended the job, not when a later copy finds it ended.
func (d *delivery[M]) terminated(st Status) {
	d.span.SetAttributes(attribute.String(d.l.names.jobStatus, string(st)))
}

// markJob sends a short span at once.
func (l *Loop[M]) markJob(ctx context.Context, name, flag string, m M) {
	attrs := append([]attribute.KeyValue{attribute.String(l.names.service, l.service), attribute.Bool(flag, true)}, l.jobAttrs(m.JobRef())...)
	_, span := l.tracer.Start(ctx, name, trace.WithAttributes(append(attrs, l.codec.Attributes(m)...)...))
	span.End()
}

func (l *Loop[M]) jobAttrs(ref Ref) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String(l.names.jobKind, ref.Kind), attribute.String(l.names.jobID, ref.ID)}
}

func (l *Loop[M]) invoke(ctx context.Context, logger *slog.Logger, fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			logger.ErrorContext(ctx, "handler panicked", "cause_type", fmt.Sprintf("%T", p), "stack", string(debug.Stack()))
			err = fmt.Errorf("gobworker: panicked (%T)", p)
		}
	}()
	return fn()
}

// backoff jitters the wait by 10% so jobs that failed together aren't requeued together. requeue
// caps it at the queue's maximum delay.
func (l *Loop[M]) backoff(spec Spec[M], failures int) time.Duration {
	return time.Duration(float64(spec.backoffAfter(failures)) * (0.9 + 0.2*l.rand()))
}

// protect adds jr's deadline on its first call and protects up to the latest deadline of the running
// jobs, calling the protector only when that goes past the current protection. When refused, the
// jobs run unprotected and the next heartbeat retries.
func (l *Loop[M]) protect(ctx context.Context, jr *jobRun[M]) {
	if jr.spec.Protect == 0 || l.protector == nil {
		return
	}
	p := &l.protection
	// The protector is called under the lock so that its state follows the order of the changes.
	p.mu.Lock()
	defer p.mu.Unlock()
	now := l.clock.Now()
	if _, ok := p.holds[jr]; !ok {
		p.holds[jr] = now.Add(jr.spec.Protect)
	}
	var target time.Time
	for _, t := range p.holds {
		if t.After(target) {
			target = t
		}
	}
	if !target.After(p.until) {
		return
	}
	if err := l.protector.Protect(ctx, target.Sub(now)); err != nil {
		jr.d.logger.WarnContext(ctx, "can't set task protection; running unprotected", "error", err)
		return
	}
	p.until = target
}

// release drops jr's deadline and unprotects when no running job holds one.
func (l *Loop[M]) release(ctx context.Context, jr *jobRun[M]) {
	p := &l.protection
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.holds[jr]; !ok {
		return
	}
	delete(p.holds, jr)
	l.unprotectLocked(ctx)
}

// unprotect retries a failed unprotect once no job holds protection.
func (l *Loop[M]) unprotect(ctx context.Context) {
	p := &l.protection
	p.mu.Lock()
	defer p.mu.Unlock()
	l.unprotectLocked(ctx)
}

func (l *Loop[M]) unprotectLocked(ctx context.Context) {
	p := &l.protection
	if len(p.holds) > 0 || p.until.IsZero() {
		return
	}
	if err := l.protector.Unprotect(ctx); err != nil {
		l.logger.WarnContext(ctx, "can't remove task protection; retrying later", "error", err)
		return
	}
	p.until = time.Time{}
}
