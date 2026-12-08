package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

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

// handleEvent calls every subscriber, also after one fails, so that one registry's failure does not
// keep the event from the others. The first failure settles the message, else the longest requeueAfter.
func (l *Loop[M]) handleEvent(ctx context.Context, d *delivery[M], env Envelope[M]) {
	fns := d.ln.subscribers(env.Key)
	if len(fns) == 0 {
		d.keep(ctx, failNoHandler, "no subscriber")
		return
	}
	// Like a job handler, a subscriber finishes the message it has on the stop signal.
	sctx := context.WithoutCancel(ctx)
	var after time.Duration
	var failed error
	for _, fn := range fns {
		var a time.Duration
		err := l.invoke(sctx, d.logger, func() (err error) {
			a, err = fn(sctx, env.Value)
			return err
		})
		switch {
		case err == nil:
			after = max(after, a)
		case failed == nil:
			failed = err
		case errors.Is(err, ErrUnreadable):
			d.logger.WarnContext(ctx, "another subscriber can't read the body")
		default:
			d.logger.WarnContext(ctx, "another subscriber failed too", "error", err)
		}
	}
	d.settle(ctx, after, failed)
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
