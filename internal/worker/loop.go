package worker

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
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Deps are what a Loop runs on.
type Deps[M Message] struct {
	// Service names the service in items, logs and telemetry.
	Service string
	// Options fill the zero fields of the registries' job kinds; zero fields take the library defaults.
	Options Options
	// Queues name the queues the loop reads, how many messages it handles at once on each, and the
	// registries, or parts of registries, that handle them. They are read independently: no limit is
	// shared across them and none is read first.
	Queues []QueueConfig[M]
	// OpenQueue opens a queue Queues names. The loop calls it once per queue, on the first of Run,
	// Once and a job the default dispatcher sends there, and again only after a failed call; the
	// context has a CallTimeout deadline and ends when OpenQueue returns.
	OpenQueue func(ctx context.Context, name string) (Queue, error)
	// Store keeps the job items.
	Store Store[M]
	// Codec reads queue bodies and writes the messages the loop sends.
	Codec Codec[M]
	// RunCodec is needed when a registry lists periods.
	RunCodec RunCodec[M]
	// Dispatch starts the jobs the library sends itself: the units of long scheduled tasks, and the jobs
	// of Trigger and Rerun. A caller may route a kind or write through its own outbox; workers call it
	// concurrently. When nil, each job goes to the queue Queues names for its kind, opened on its first
	// job, and New rejects a unit kind that no queue handles.
	Dispatch func(ctx context.Context, m M) error
	// Protector may be nil: then nothing is protected. It protects while any job runs.
	Protector Protector
	// Now is time.Now when nil. Workers call it concurrently.
	Now func() time.Time
	// Logger is slog.Default() when nil.
	Logger *slog.Logger
	// Rand is math/rand/v2's Float64 when nil. Workers call it concurrently.
	Rand func() float64
	// TracerProvider is the global one when nil.
	TracerProvider trace.TracerProvider
	// MeterProvider is the global one when nil.
	MeterProvider metric.MeterProvider
}

// Loop receives messages from the queues Deps.Queues names and handles them.
type Loop[M Message] struct {
	deps                   Deps[M]
	minProtect, maxProtect time.Duration
	dispatch               func(ctx context.Context, m M) error
	// queues opens and keeps every queue the loop reads or sends to; it is the dispatcher when
	// Deps.Dispatch is nil.
	queues  *QueueDispatcher[M]
	routes  map[string]string
	startMu sync.Mutex
	lanes   []*lane[M]

	service     string
	store       Store[M]
	codec       Codec[M]
	protector   Protector
	now         func() time.Time
	logger      *slog.Logger
	rand        func() float64
	opts        Options
	names       names
	tracer      trace.Tracer
	discarded   metric.Int64Counter
	redelivered metric.Int64Counter

	handleDuration, jobDuration metric.Float64Histogram
	leaseExpired, overdue       metric.Int64Counter
	// processDuration and consumed are nil without Options.Semconv.
	processDuration metric.Float64Histogram
	consumed        metric.Int64Counter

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
	handleDuration, jobDuration, leaseExpiredCount, overdueCount             string
	failure, requeueReason, lastReceive                                      string
}

// The values of the failure and requeue reason attributes. Dashboards read them, so tests fix them.
const (
	failHandler     = "handler"
	failPermanent   = "permanent"
	failPanic       = "panic"
	failNotTerminal = "not_terminal"
	failStore       = "store"
	failSubscriber  = "subscriber"
	failUnreadable  = "unreadable"
	failNoHandler   = "no_handler"
	failInvalid     = "invalid"
	failTakenOver   = "taken_over"

	requeueLater     = "later"
	requeueLeaseHeld = "lease_held"
	requeueReleased  = "released"
	requeueBackoff   = "backoff"
	requeueCanceling = "canceling"
)

// The OpenTelemetry messaging conventions of v1.45.0. They are in development and have renamed
// attributes between releases, so the names are written out here and fixed by tests.
const (
	semSystem          = "messaging.system.name"
	semOperationName   = "messaging.operation.name"
	semOperationType   = "messaging.operation.type"
	semDestination     = "messaging.destination.name"
	semMessageID       = "messaging.message.id"
	semErrorType       = "error.type"
	semProcessDuration = "messaging.process.duration"
	semConsumed        = "messaging.client.consumed.messages"
	semProcess         = "process"
)

var semBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Jobs run for hours, so the buckets reach past the default timeout of six.
var (
	handleBuckets = []float64{0.01, 0.1, 1, 10, 60, 300, 900, 3600, 10800, 21600, 43200}
	jobBuckets    = []float64{1, 10, 60, 300, 900, 3600, 10800, 21600, 43200, 86400}
)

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

		handleDuration:    prefix + ".worker.handle.duration",
		jobDuration:       prefix + ".job.duration",
		leaseExpiredCount: prefix + ".worker.lease_expired",
		overdueCount:      prefix + ".worker.overdue",
		failure:           prefix + ".worker.error",
		requeueReason:     prefix + ".worker.requeue_reason",
		lastReceive:       prefix + ".worker.last_receive",
	}
}

// New checks the dependencies, the options and the shape of the configuration. It opens nothing, so
// a process that only calls Trigger or Rerun opens no queue it does not send to. Run and Once open
// the queues and check the job kinds against their limits.
func New[M Message](d Deps[M]) (*Loop[M], error) {
	if d.Service == "" || d.OpenQueue == nil || d.Store == nil || d.Codec == nil {
		return nil, errors.New("gobworker: missing dependencies")
	}
	now, logger := orNow(d.Now), orLogger(d.Logger)
	opts := d.Options.withDefaults()
	if err := opts.validate(); err != nil {
		return nil, err
	}
	// Copies keep a caller's later change to the slices from reaching Run.
	d.Queues = slices.Clone(d.Queues)
	for i := range d.Queues {
		d.Queues[i].Registries = slices.Clone(d.Queues[i].Registries)
		d.Queues[i].Parts = slices.Clone(d.Queues[i].Parts)
		for j := range d.Queues[i].Parts {
			p := &d.Queues[i].Parts[j]
			p.Jobs, p.Schedules = slices.Clone(p.Jobs), slices.Clone(p.Schedules)
		}
	}
	cfg := config[M]{Queues: d.Queues}
	if err := cfg.validate(); err != nil {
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
	handleDuration, err := meter.Float64Histogram(n.handleDuration,
		metric.WithUnit("s"),
		metric.WithDescription("Time from receiving a message to settling it"),
		metric.WithExplicitBucketBoundaries(handleBuckets...))
	if err != nil {
		return nil, err
	}
	jobDuration, err := meter.Float64Histogram(n.jobDuration,
		metric.WithUnit("s"),
		metric.WithDescription("Time from a job's first take to its end"),
		metric.WithExplicitBucketBoundaries(jobBuckets...))
	if err != nil {
		return nil, err
	}
	leaseExpired, err := meter.Int64Counter(n.leaseExpiredCount,
		metric.WithUnit("{job}"),
		metric.WithDescription("Takeovers of a job whose lease ran out unreleased"))
	if err != nil {
		return nil, err
	}
	overdue, err := meter.Int64Counter(n.overdueCount,
		metric.WithUnit("{job}"),
		metric.WithDescription("Takes of a job that ran past its timeout"))
	if err != nil {
		return nil, err
	}
	var processDuration metric.Float64Histogram
	var consumed metric.Int64Counter
	if opts.Semconv {
		if processDuration, err = meter.Float64Histogram(semProcessDuration,
			metric.WithUnit("s"),
			metric.WithDescription("Duration of processing operation."),
			metric.WithExplicitBucketBoundaries(semBuckets...)); err != nil {
			return nil, err
		}
		if consumed, err = meter.Int64Counter(semConsumed,
			metric.WithUnit("{message}"),
			metric.WithDescription("Number of messages that were delivered to the application.")); err != nil {
			return nil, err
		}
	}
	r := d.Rand
	if r == nil {
		r = rand.Float64
	}
	var minProtect, maxProtect time.Duration
	if d.Protector != nil {
		minProtect, maxProtect = d.Protector.Limits()
	}
	routes, jobKinds, err := cfg.routes(opts)
	if err != nil {
		return nil, err
	}
	if d.Dispatch == nil {
		if err := checkUnitKinds(d.Queues, jobKinds); err != nil {
			return nil, err
		}
	}
	l := &Loop[M]{
		deps:        d,
		minProtect:  minProtect,
		maxProtect:  maxProtect,
		service:     d.Service,
		store:       d.Store,
		codec:       d.Codec,
		protector:   d.Protector,
		protection:  protection[M]{holds: map[*jobRun[M]]time.Time{}},
		now:         now,
		logger:      logger,
		rand:        r,
		opts:        opts,
		names:       n,
		tracer:      tp.Tracer(instrumentationName),
		discarded:   discarded,
		redelivered: redelivered,

		handleDuration: handleDuration,
		jobDuration:    jobDuration,
		leaseExpired:   leaseExpired,
		overdue:        overdue,

		processDuration: processDuration,
		consumed:        consumed,
	}
	l.routes = routes
	l.queues = newQueueDispatcher(d.Service, d.Codec, func(ctx context.Context, name string) (Queue, error) {
		return openQueue(ctx, d, name, opts.CallTimeout)
	}, routes)
	l.dispatch = d.Dispatch
	if l.dispatch == nil {
		l.dispatch = l.queues.Dispatch
	}
	return l, nil
}

// start opens every configured queue and checks the job kinds of each, including the trigger kinds
// of scheduled tasks, against that queue's and the protector's limits, once per loop.
func (l *Loop[M]) start(ctx context.Context) error {
	l.startMu.Lock()
	defer l.startMu.Unlock()
	if l.lanes != nil {
		return nil
	}
	d := l.deps
	if err := l.checkUnchanged(); err != nil {
		return err
	}
	queues, err := openQueues(ctx, d, l.queues.sender)
	if err != nil {
		return err
	}
	lanes := make([]*lane[M], 0, len(d.Queues))
	for i, qc := range d.Queues {
		ln, err := newLane(d, qc, queues[i], l.dispatch, l.opts, l.minProtect, l.maxProtect, l.logger)
		if err != nil {
			return err
		}
		lanes = append(lanes, ln)
	}
	for _, ln := range lanes {
		if ln.limits.MaxReceives == 0 {
			l.logger.WarnContext(ctx, "queue reports no receive limit; a kept message returns for as long as the queue retains it", "queue", ln.name)
		}
	}
	l.lanes = lanes
	return nil
}

// checkUnchanged repeats the checks of New on the registries, which a caller may have added to
// since: the routes New gave the dispatcher must still hold.
func (l *Loop[M]) checkUnchanged() error {
	routes, jobKinds, err := config[M]{Queues: l.deps.Queues}.routes(l.opts)
	if err != nil {
		return err
	}
	if !maps.Equal(routes, l.routes) {
		return errors.New("gobworker: job kinds or schedules were registered after New")
	}
	if l.deps.Dispatch == nil {
		return checkUnitKinds(l.deps.Queues, jobKinds)
	}
	return nil
}

// openQueues tries every queue so that one deploy reports all the missing ones, not just the first.
// open keeps what it opened, so a queue that Trigger or Rerun opened, or that opened before another
// failed, is not opened again.
func openQueues[M Message](ctx context.Context, d Deps[M], open func(ctx context.Context, name string) (Queue, error)) ([]Queue, error) {
	queues := make([]Queue, len(d.Queues))
	var parts []string
	var errs []any
	for i, qc := range d.Queues {
		q, err := open(ctx, qc.Name)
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

// checkUnitKinds is for the default dispatcher only: a caller's dispatcher may route a kind elsewhere.
func checkUnitKinds[M Message](queues []QueueConfig[M], jobKinds map[string]string) error {
	for _, qc := range queues {
		for _, s := range qc.selections() {
			for _, name := range slices.Sorted(maps.Keys(s.periods)) {
				sj, ok := s.registry.scheduledJobs[name]
				if !ok {
					continue
				}
				if kind := sj.Kind; jobKinds[kind] == "" {
					return fmt.Errorf("gobworker: schedule %s sends units of job kind %s, which no queue handles", name, kind)
				}
			}
		}
	}
	return nil
}

func newLane[M Message](d Deps[M], qc QueueConfig[M], q Queue, dispatch func(ctx context.Context, m M) error, opts Options, minProtect, maxProtect time.Duration, logger *slog.Logger) (*lane[M], error) {
	jobs, err := laneJobs(qc, dispatch, opts, d.Service, d.RunCodec, logger)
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
		if err := checkProtect(s, d.Protector != nil, minProtect, maxProtect); err != nil {
			return nil, fmt.Errorf("gobworker: queue %s: job kind %s: %w", qc.Name, kind, err)
		}
	}
	return &lane[M]{name: qc.Name, queue: q, limits: limits, selections: qc.selections(), jobs: jobs, concurrency: max(qc.Concurrency, 1)}, nil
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
	if l.MaxReceives < 0 {
		return fmt.Errorf("the queue's maximum receives %d is negative", l.MaxReceives)
	}
	if o.Semconv && l.System == "" {
		return errors.New("the queue reports no messaging system, which Options.Semconv needs")
	}
	return nil
}

func checkProtect[M Message](s Spec[M], hasProtector bool, minimum, maximum time.Duration) error {
	if !hasProtector || s.Protect == 0 {
		return nil
	}
	if (minimum > 0 && s.Protect < minimum) || (maximum > 0 && s.Protect > maximum) {
		return fmt.Errorf("protection %v is outside the protector's %v to %v", s.Protect, minimum, maximum)
	}
	return nil
}

func orNow(now func() time.Time) func() time.Time {
	if now == nil {
		return time.Now
	}
	return now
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
// Run first opens every configured queue, refuses to start if any can't be opened, and names every
// such queue in its error.
func (l *Loop[M]) Run(ctx context.Context) error {
	if err := l.start(ctx); err != nil {
		return err
	}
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
	if err := l.start(ctx); err != nil {
		return err
	}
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
	// What the handle span and the duration record say; empty ones are left out.
	outcome, failure, requeueReason, jobKind, jobStatus string
}

func (d *delivery[M]) settled(outcome string) {
	d.outcome = outcome
	d.span.SetAttributes(attribute.String(d.l.names.outcome, outcome))
}

func (d *delivery[M]) fail(kind string) {
	d.failure = kind
	d.span.SetAttributes(attribute.String(d.l.names.failure, kind))
}

// record runs when the message is settled, also when a panic passes through.
func (d *delivery[M]) record(ctx context.Context, start time.Time) {
	// Only a panic outside the handler leaves a message unsettled.
	if d.outcome == "" {
		d.settled("keep")
		d.fail(failPanic)
	}
	n := d.l.names
	attrs := []attribute.KeyValue{attribute.String(n.service, d.l.service), attribute.String(n.queue, d.ln.name)}
	for key, v := range map[string]string{
		n.eventType: d.typ, n.jobKind: d.jobKind, n.outcome: d.outcome, n.failure: d.failure,
		n.requeueReason: d.requeueReason, n.jobStatus: d.jobStatus,
	} {
		if v != "" {
			attrs = append(attrs, attribute.String(key, v))
		}
	}
	if limit := d.ln.limits.MaxReceives; limit > 0 && d.r.ReceiveCount >= limit && (d.outcome == "retry" || d.outcome == "keep") {
		d.span.SetAttributes(attribute.Bool(n.lastReceive, true))
		attrs = append(attrs, attribute.Bool(n.lastReceive, true))
	}
	took := d.l.now().Sub(start).Seconds()
	d.l.handleDuration.Record(ctx, took, metric.WithAttributes(attrs...))
	if !d.l.opts.Semconv {
		return
	}
	sem := []attribute.KeyValue{attribute.String(semOperationName, semProcess), attribute.String(semSystem, d.ln.limits.System), attribute.String(semDestination, d.ln.name)}
	if d.failure != "" {
		sem = append(sem, attribute.String(semErrorType, d.failure))
		d.span.SetAttributes(attribute.String(semErrorType, d.failure))
		d.span.SetStatus(codes.Error, d.failure)
	}
	d.l.processDuration.Record(ctx, took, metric.WithAttributes(sem...))
	d.l.consumed.Add(ctx, 1, metric.WithAttributes(sem...))
}

// ack deletes even after the stop signal; an undeleted message comes back and uses up a receive.
func (d *delivery[M]) ack(ctx context.Context) {
	d.settled("ack")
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

func (d *delivery[M]) requeue(ctx context.Context, reason string, delay time.Duration) {
	d.settled("requeue")
	d.requeueReason = reason
	d.span.SetAttributes(attribute.String(d.l.names.requeueReason, reason))
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.l.opts.CallTimeout)
	defer cancel()
	if err := d.ln.queue.Requeue(dctx, d.r, d.ln.clampDelay(delay)); err != nil {
		d.logger.WarnContext(ctx, "can't requeue the message; waiting for redelivery", "error", err)
	}
}

// keep leaves the visibility as is. Only a code fix lets it through, so it comes back after the
// visibility timeout and moves to the dead-letter queue at the maximum receive count.
func (d *delivery[M]) keep(ctx context.Context, kind, why string, args ...any) {
	d.settled("keep")
	d.fail(kind)
	attrs := append([]any{"reason", why}, args...)
	d.logger.WarnContext(ctx, "waiting for redelivery", attrs...)
}

// retry is for a failure that waiting can fix: it extends the visibility by the receive count. If
// that fails, the current visibility stands.
func (d *delivery[M]) retry(ctx context.Context, kind, why string, args ...any) {
	d.settled("retry")
	d.fail(kind)
	// Jittered like a backoff, and capped again: Run checked RedeliveryMax against the queue's limit.
	v := min(d.l.jitter(redeliveryVisibility(d.l.opts.RedeliveryBase, d.l.opts.RedeliveryMax, d.r.ReceiveCount)), d.l.opts.RedeliveryMax)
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
	remaining := leaseUntil.Sub(d.l.now())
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
	name := "worker.handle"
	attrs := []attribute.KeyValue{attribute.String(l.names.service, l.service), attribute.String(l.names.queue, ln.name), attribute.Int(l.names.receiveCount, r.ReceiveCount)}
	if l.opts.Semconv {
		name = semProcess + " " + ln.name
		attrs = append(attrs, attribute.String(semSystem, ln.limits.System), attribute.String(semOperationName, semProcess),
			attribute.String(semOperationType, semProcess), attribute.String(semDestination, ln.name), attribute.String(semMessageID, r.ID))
	}
	ctx, span := l.tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...))
	defer span.End()
	d := &delivery[M]{l: l, ln: ln, r: r, span: span, logger: l.logger.With("queue", ln.name, "message_id", r.ID, "receive_count", r.ReceiveCount)}
	defer d.record(ctx, l.now())
	env, err := l.codec.Decode(r.Body)
	d.describe(env)
	switch {
	case errors.Is(err, ErrInvalid):
		d.discard(ctx, err)
		return
	case err != nil:
		d.keep(ctx, failUnreadable, "unreadable message")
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
		d.keep(ctx, failUnreadable, "unknown envelope kind")
	}
}

// discard deletes a message that retrying can't fix, and counts it.
func (d *delivery[M]) discard(ctx context.Context, err error) {
	d.logger.ErrorContext(ctx, "discarded an invalid message", "error", err)
	d.l.discarded.Add(ctx, 1, metric.WithAttributes(attribute.String(d.l.names.service, d.l.service), attribute.String(d.l.names.eventType, d.typ)))
	d.fail(failInvalid)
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
		d.keep(ctx, failNoHandler, "no subscriber")
		return
	}
	// Like a job handler, a subscriber finishes the message it has on the stop signal.
	sctx := context.WithoutCancel(ctx)
	var after time.Duration
	err := l.invoke(sctx, d.logger, func() (err error) {
		after, err = fn(sctx, env.Value)
		return err
	})
	d.settle(ctx, after, err)
}

func (d *delivery[M]) settle(ctx context.Context, after time.Duration, err error) {
	switch {
	case errors.Is(err, ErrUnreadable):
		d.keep(ctx, failUnreadable, "unreadable body")
	case err != nil:
		d.retry(ctx, failureOf(err, failSubscriber), "event handling failed", "error", err)
	case after > 0:
		d.requeue(ctx, requeueLater, after)
	default:
		d.ack(ctx)
	}
}

func (l *Loop[M]) handleJob(ctx context.Context, d *delivery[M], m M) {
	ref := m.JobRef()
	d.logger = d.logger.With("job_id", ref.ID, "kind", ref.Kind)
	d.jobKind = ref.Kind
	d.span.SetAttributes(append(l.jobAttrs(ref), l.codec.Attributes(m)...)...)
	spec, ok := d.ln.jobs[ref.Kind]
	if !ok {
		d.keep(ctx, failNoHandler, "no handler for the kind")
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
	now := l.now()
	tctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	it, err := l.store.Take(tctx, l.service, m, lease, now)
	cancel()
	if err == nil {
		return it, true
	}
	if !errors.Is(err, ErrExists) {
		d.retry(ctx, failStore, "can't write the job item", "error", err)
		return Item[M]{}, false
	}
	ref := m.JobRef()
	gctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	it, err = l.store.Get(gctx, ref.Partition, ref.ID)
	cancel()
	if err != nil {
		d.retry(ctx, failStore, "can't read the job item", "error", err)
		return Item[M]{}, false
	}
	if it.Status.terminal() {
		d.ack(ctx)
		return it, false
	}
	if !it.LeaseUntil.Before(now) {
		// Another worker holds it. At the lease's last instant a zero delay would come straight back.
		d.requeue(ctx, requeueLeaseHeld, max(it.LeaseUntil.Sub(now), time.Second))
		return it, false
	}
	if it.Status == StatusRunning || it.Status == StatusFinalizing {
		return l.retake(ctx, d, it, spec.MaxErrors, lease, now)
	}
	cctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	err = l.store.CancelExpired(cctx, it.claim(), now)
	cancel()
	if err != nil {
		d.retry(ctx, failStore, "can't finish the cancellation", "error", err)
		return it, false
	}
	it.Status, it.FinishedAt = StatusCanceled, now
	d.terminated(ctx, it)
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
		d.retry(ctx, failStore, "can't take the job item over", "error", err)
		return it, false
	}
	if countFailure {
		// The job span is sent only when the handler returns, which a job that keeps dying never does.
		l.markJob(ctx, "worker.job.lease_expired", l.names.leaseExpired, seen.Message)
		l.leaseExpired.Add(ctx, 1, metric.WithAttributes(attribute.String(l.names.service, l.service), attribute.String(l.names.jobKind, d.jobKind)))
	}
	if it.Status.terminal() {
		d.terminated(ctx, it)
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
	// overdueCounted keeps the counter at one per take; the span repeats.
	overdueCounted bool
}

func (l *Loop[M]) run(ctx context.Context, d *delivery[M], spec Spec[M], it Item[M]) {
	d.logger = d.logger.With("attempt", it.Attempt)
	jr := &jobRun[M]{l: l, d: d, spec: spec, claim: it.claim(), extending: true, overdueAt: it.CreatedAt.Add(spec.Timeout)}
	hctx := l.codec.Context(context.WithoutCancel(ctx), it.Message)
	d.extend(hctx, it.LeaseUntil)
	l.protect(hctx, jr)

	stop := make(chan struct{})
	task := NewTask(it, l.store, stop, spec.Lease, l.now)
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
	case cur.Status.terminal():
		if cur.Attempt == jr.claim.Attempt {
			jr.d.terminated(ctx, cur)
		}
		jr.d.ack(ctx)
		jr.deleted, jr.extending = true, false
	case cur.Attempt != jr.claim.Attempt:
		jr.d.logger.WarnContext(ctx, "another worker took the job over", "current_attempt", cur.Attempt)
		jr.extending = false
	case cur.LeaseUntil.Before(jr.l.now()):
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
	if cur.Status != StatusRunning || jr.l.now().Before(jr.overdueAt) {
		return
	}
	jr.l.markJob(ctx, "worker.job.overdue", jr.l.names.overdue, cur.Message)
	if !jr.overdueCounted {
		jr.overdueCounted = true
		jr.l.overdue.Add(ctx, 1, metric.WithAttributes(attribute.String(jr.l.names.service, jr.l.service), attribute.String(jr.l.names.jobKind, jr.d.jobKind)))
	}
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
		jr.d.retry(ctx, failStore, "can't read the job item", "error", err)
		return
	}
	if !cur.Status.terminal() {
		kind := failNotTerminal
		if cur.Attempt != jr.claim.Attempt {
			kind = failTakenOver
		}
		jr.d.keep(ctx, kind, "handler returned without a terminal item", "status", cur.Status)
		return
	}
	// A handler whose job was taken over finds the item ended by the newer attempt.
	if cur.Attempt == jr.claim.Attempt {
		jr.d.terminated(ctx, cur)
	}
	jr.d.ack(ctx)
}

func (jr *jobRun[M]) released(ctx context.Context) {
	rctx, cancel := context.WithTimeout(ctx, jr.l.opts.CallTimeout)
	err := jr.l.store.Release(rctx, jr.claim, jr.l.now())
	cancel()
	if err != nil {
		jr.d.retry(ctx, writeFailure(err), "can't write the release", "error", err)
		return
	}
	jr.d.logger.InfoContext(ctx, "released the job on stop signal")
	jr.d.requeue(ctx, requeueReleased, 0)
}

func (jr *jobRun[M]) failed(ctx context.Context, cause error) {
	fctx, cancel := context.WithTimeout(ctx, jr.l.opts.CallTimeout)
	cur, err := jr.l.store.Fail(fctx, jr.claim, cause.Error(), IsPermanent(cause), jr.spec.MaxErrors, jr.l.now())
	cancel()
	if err != nil {
		jr.d.retry(ctx, writeFailure(err), "can't write the failure", "error", err, "cause", cause)
		return
	}
	jr.d.logger.WarnContext(ctx, "job handler failed", "failures", cur.Failures, "error", cause)
	kind := failHandler
	if IsPermanent(cause) {
		kind = failPermanent
	}
	jr.d.fail(failureOf(cause, kind))
	switch {
	case cur.Status.terminal():
		jr.d.terminated(ctx, cur)
		jr.d.ack(ctx)
	case cur.Status == StatusCanceling:
		// A delay would leave it canceling for that long.
		jr.d.requeue(ctx, requeueCanceling, 0)
	default:
		jr.d.requeue(ctx, requeueBackoff, jr.l.backoff(jr.spec, cur.Failures))
	}
}

// terminated is for the receive that ended the job, not for a later copy that finds it ended.
func (d *delivery[M]) terminated(ctx context.Context, it Item[M]) {
	n := d.l.names
	d.jobStatus = string(it.Status)
	d.span.SetAttributes(attribute.String(n.jobStatus, d.jobStatus))
	end := it.FinishedAt
	if end.IsZero() {
		end = d.l.now()
	}
	d.l.jobDuration.Record(ctx, end.Sub(it.CreatedAt).Seconds(), metric.WithAttributes(
		attribute.String(n.service, d.l.service), attribute.String(n.jobKind, d.jobKind), attribute.String(n.jobStatus, d.jobStatus)))
}

type panicError struct{ cause string }

func (e *panicError) Error() string { return "gobworker: panicked (" + e.cause + ")" }

// writeFailure tells a write refused because the job is no longer this attempt's from a failing store.
func writeFailure(err error) string {
	if errors.Is(err, ErrConflict) {
		return failTakenOver
	}
	return failStore
}

func failureOf(err error, otherwise string) string {
	if _, ok := errors.AsType[*panicError](err); ok {
		return failPanic
	}
	return otherwise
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
			err = &panicError{cause: fmt.Sprintf("%T", p)}
		}
	}()
	return fn()
}

// backoff jitters the wait by 10% so jobs that failed together aren't requeued together. requeue
// caps it at the queue's maximum delay.
func (l *Loop[M]) backoff(spec Spec[M], failures int) time.Duration {
	return l.jitter(spec.backoffAfter(failures))
}

func (l *Loop[M]) jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.9 + 0.2*l.rand()))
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
	now := l.now()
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
	// The handler's context, which this is, has no deadline.
	pctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	defer cancel()
	if err := l.protector.Protect(pctx, target.Sub(now)); err != nil {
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
	uctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	defer cancel()
	if err := l.protector.Unprotect(uctx); err != nil {
		l.logger.WarnContext(ctx, "can't remove task protection; retrying later", "error", err)
		return
	}
	p.until = time.Time{}
}
