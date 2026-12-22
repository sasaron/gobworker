// Package worker implements gobworker: it runs jobs and event handlers from a message queue. A job
// keeps its state in a job item, so a job survives redelivery, worker restarts and deploys, and runs
// to a terminal status at most once per attempt number.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/registry"
	"github.com/sasaron/gobworker/internal/telemetry"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Deps are what a Loop runs on.
type Deps[M job.Message] struct {
	// Service names the service in items, logs and telemetry.
	Service string
	// Options fill the zero fields of the registries' job kinds; zero fields take the library defaults.
	Options job.Options
	// Queues name the queues the loop reads, how many messages it handles at once on each, and the
	// registries, or parts of registries, that handle them. They are read independently: no limit is
	// shared across them and none is read first.
	Queues []registry.QueueConfig[M]
	// OpenQueue opens a queue Queues names. The loop calls it once per queue, on the first of Run,
	// Once and a job the default dispatcher sends there, and again only after a failed call; the
	// context has a CallTimeout deadline and ends when OpenQueue returns.
	OpenQueue func(ctx context.Context, name string) (job.Queue, error)
	// Store keeps the job items.
	Store job.Store[M]
	// Codec reads queue bodies and writes the messages the loop sends.
	Codec job.Codec[M]
	// RunCodec is needed when a registry lists periods.
	RunCodec job.RunCodec[M]
	// Dispatch starts the jobs the library sends itself: the units of long scheduled tasks, and the jobs
	// of Trigger and Rerun. A caller may route a kind or write through its own outbox; workers call it
	// concurrently. When nil, each job goes to the queue Queues names for its kind, opened on its first
	// job, and New rejects a unit kind that no queue handles.
	Dispatch func(ctx context.Context, m M) error
	// Protector may be nil: then nothing is protected. It protects while any job runs.
	Protector job.Protector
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
type Loop[M job.Message] struct {
	env[M]

	deps                   Deps[M]
	minProtect, maxProtect time.Duration
	// queues opens and keeps every queue the loop reads or sends to; it is the dispatcher when
	// Deps.Dispatch is nil.
	queues  *QueueDispatcher[M]
	routes  map[string]string
	startMu sync.Mutex
	lanes   []*lane[M]
}

// New checks the dependencies, the options and the shape of the configuration. It opens nothing, so
// a process that only calls Trigger or Rerun opens no queue it does not send to. Run and Once open
// the queues and check the job kinds against their limits.
func New[M job.Message](d Deps[M]) (*Loop[M], error) {
	if d.Service == "" || d.OpenQueue == nil || d.Store == nil || d.Codec == nil {
		return nil, errors.New("gobworker: missing dependencies")
	}
	now, logger := orNow(d.Now), orLogger(d.Logger)
	opts, err := job.ResolveOptions(d.Options)
	if err != nil {
		return nil, err
	}
	d.Queues = registry.CloneQueues(d.Queues)
	cfg := registry.Config[M]{Queues: d.Queues}
	routes, jobKinds, err := cfg.Routes(opts)
	if err != nil {
		return nil, err
	}
	n := telemetry.NewNames(opts.Prefix)
	ins, err := telemetry.NewInstruments(orMeterProvider(d.MeterProvider).Meter(telemetry.Scope), n, opts.Semconv)
	if err != nil {
		return nil, err
	}
	var minProtect, maxProtect time.Duration
	if d.Protector != nil {
		minProtect, maxProtect = d.Protector.Limits()
	}
	if d.Dispatch == nil {
		if err := cfg.CheckUnitKinds(jobKinds); err != nil {
			return nil, err
		}
	}
	queues := newQueueDispatcher(d.Service, d.Codec, func(ctx context.Context, name string) (job.Queue, error) {
		return openQueue(ctx, d, name, opts.CallTimeout)
	}, routes)
	dispatch := d.Dispatch
	if dispatch == nil {
		dispatch = queues.Dispatch
	}
	return &Loop[M]{
		env: env[M]{
			service:    d.Service,
			config:     cfg,
			store:      d.Store,
			codec:      d.Codec,
			runCodec:   d.RunCodec,
			dispatch:   dispatch,
			now:        now,
			logger:     logger,
			rand:       orRand(d.Rand),
			opts:       opts,
			names:      n,
			tracer:     orTracerProvider(d.TracerProvider).Tracer(telemetry.Scope),
			metrics:    ins,
			protection: newProtection(d.Protector, now, opts.CallTimeout, logger),
		},
		deps:       d,
		minProtect: minProtect,
		maxProtect: maxProtect,
		queues:     queues,
		routes:     routes,
	}, nil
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
		switch {
		case ln.limits.MaxReceivesUnknown != "":
			l.logger.WarnContext(ctx, "queue's receive limit is unknown; the last receive is not marked, and a queue without a limit is not reported", "queue", ln.name, "reason", ln.limits.MaxReceivesUnknown)
		case ln.limits.MaxReceives == 0:
			l.logger.WarnContext(ctx, "queue reports no receive limit; a kept message returns for as long as the queue retains it", "queue", ln.name)
		}
	}
	l.lanes = lanes
	return nil
}

// checkUnchanged repeats the checks of New on the registries, which a caller may have added to
// since: the routes New gave the dispatcher must still hold.
func (l *Loop[M]) checkUnchanged() error {
	routes, jobKinds, err := l.config.Routes(l.opts)
	if err != nil {
		return err
	}
	if !maps.Equal(routes, l.routes) {
		return errors.New("gobworker: job kinds or schedules were registered after New")
	}
	if l.deps.Dispatch == nil {
		return l.config.CheckUnitKinds(jobKinds)
	}
	return nil
}

// openQueues tries every queue so that one deploy reports all the missing ones, not just the first.
// open keeps what it opened, so a queue that Trigger or Rerun opened, or that opened before another
// failed, is not opened again.
func openQueues[M job.Message](ctx context.Context, d Deps[M], open func(ctx context.Context, name string) (job.Queue, error)) ([]job.Queue, error) {
	queues := make([]job.Queue, len(d.Queues))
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

func openQueue[M job.Message](ctx context.Context, d Deps[M], name string, timeout time.Duration) (job.Queue, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	q, err := d.OpenQueue(ctx, name)
	if err == nil && q == nil {
		err = errors.New("OpenQueue returned no queue")
	}
	return q, err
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

func orMeterProvider(p metric.MeterProvider) metric.MeterProvider {
	if p == nil {
		return otel.GetMeterProvider()
	}
	return p
}

func orTracerProvider(p trace.TracerProvider) trace.TracerProvider {
	if p == nil {
		return otel.GetTracerProvider()
	}
	return p
}

func orRand(r func() float64) func() float64 {
	if r == nil {
		return rand.Float64
	}
	return r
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
		l.protection.unprotect(ctx)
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
	l.protection.unprotect(ctx)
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
