package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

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
	// A take cut off by the stop signal may have been written, and nobody would hold it.
	ctx = context.WithoutCancel(ctx)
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
	if it.Status.Terminal() {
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
		d.retry(ctx, writeFailure(err), "can't finish the cancellation", "error", err)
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
		d.retry(ctx, writeFailure(err), "can't take the job item over", "error", err)
		return it, false
	}
	if countFailure {
		// The job span is sent only when the handler returns, which a job that keeps dying never does.
		l.markJob(ctx, "worker.job.lease_expired", l.names.leaseExpired, seen.Message)
		l.leaseExpired.Add(ctx, 1, metric.WithAttributes(attribute.String(l.names.service, l.service), attribute.String(l.names.jobKind, d.jobKind)))
	}
	if it.Status.Terminal() {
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
	// expired means the last tick saw the lease run out.
	expired bool
	// protectUntil is the start of the job plus Spec.Protect.
	protectUntil time.Time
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
	if ctx.Err() != nil {
		jr.released(hctx)
		return
	}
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
	case cur.Status.Terminal():
		jr.ended(ctx, cur)
		jr.d.ack(ctx)
		jr.deleted, jr.extending = true, false
	case cur.Attempt != jr.claim.Attempt:
		jr.d.logger.WarnContext(ctx, "another worker took the job over", "current_attempt", cur.Attempt)
		jr.extending = false
	case cur.LeaseUntil.Before(jr.l.now()):
		if !jr.expired {
			jr.d.logger.ErrorContext(ctx, "lease expired and is not extended; stopping visibility extension")
		}
		jr.expired = true
		jr.l.release(ctx, jr)
	default:
		// A late checkpoint renews the lease when no other worker took the job over.
		jr.expired = false
		jr.d.extend(ctx, cur.LeaseUntil)
		jr.overdue(ctx, cur)
		// Not after the stop signal.
		if !jr.stopping {
			jr.l.protect(ctx, jr)
		}
	}
}

// ended records the end of the job when this attempt wrote it. The handler never writes failed, so a
// failed item is another worker's takeover at the limit, which keeps the attempt as CancelExpired does.
func (jr *jobRun[M]) ended(ctx context.Context, cur Item[M]) {
	if cur.Attempt == jr.claim.Attempt && cur.Status != StatusFailed && !cur.expiredCancel() {
		jr.d.terminated(ctx, cur)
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
	if !cur.Status.Terminal() {
		kind := failNotTerminal
		if cur.Attempt != jr.claim.Attempt {
			kind = failTakenOver
		}
		jr.d.keep(ctx, kind, "handler returned without a terminal item", "status", cur.Status)
		return
	}
	jr.ended(ctx, cur)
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
	case cur.Status.Terminal():
		jr.d.terminated(ctx, cur)
		jr.d.ack(ctx)
	case cur.Status == StatusCanceling:
		// A delay would leave it canceling for that long.
		jr.d.requeue(ctx, requeueCanceling, 0)
	default:
		jr.d.requeue(ctx, requeueBackoff, jr.l.backoff(jr.spec, cur.Failures))
	}
}

type panicError struct{ cause string }

func (e *panicError) Error() string { return "gobworker: panicked (" + e.cause + ")" }

func (l *Loop[M]) invoke(ctx context.Context, logger *slog.Logger, fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			stack := debug.Stack()
			if u, ok := p.(*unitPanic); ok {
				p, stack = u.value, u.stack
			}
			logger.ErrorContext(ctx, "handler panicked", "cause_type", fmt.Sprintf("%T", p), "stack", string(stack))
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
