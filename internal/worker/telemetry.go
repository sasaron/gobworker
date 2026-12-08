package worker

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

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

// instruments are the loop's metrics. processDuration and consumed are nil without Options.Semconv.
type instruments struct {
	discarded, redelivered, leaseExpired, overdue, consumed metric.Int64Counter
	handleDuration, jobDuration, processDuration            metric.Float64Histogram
}

func newInstruments(meter metric.Meter, n names, semconv bool) (instruments, error) {
	var errs []error
	counter := func(name, unit, description string) metric.Int64Counter {
		c, err := meter.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(description))
		errs = append(errs, err)
		return c
	}
	histogram := func(name, description string, buckets []float64) metric.Float64Histogram {
		h, err := meter.Float64Histogram(name, metric.WithUnit("s"), metric.WithDescription(description), metric.WithExplicitBucketBoundaries(buckets...))
		errs = append(errs, err)
		return h
	}
	ins := instruments{
		discarded:      counter(n.discarded, "{message}", "Messages deleted because their content was invalid"),
		redelivered:    counter(n.redelivered, "{message}", "Messages handled and deleted on their second or later receive"),
		leaseExpired:   counter(n.leaseExpiredCount, "{job}", "Takeovers of a job whose lease ran out unreleased"),
		overdue:        counter(n.overdueCount, "{job}", "Takes of a job that ran past its timeout"),
		handleDuration: histogram(n.handleDuration, "Time from receiving a message to settling it", handleBuckets),
		jobDuration:    histogram(n.jobDuration, "Time from a job's first take to its end", jobBuckets),
	}
	if semconv {
		ins.processDuration = histogram(semProcessDuration, "Duration of processing operation.", semBuckets)
		ins.consumed = counter(semConsumed, "{message}", "Number of messages that were delivered to the application.")
	}
	return ins, errors.Join(errs...)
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

		handleDuration:    prefix + ".worker.handle.duration",
		jobDuration:       prefix + ".job.duration",
		leaseExpiredCount: prefix + ".worker.lease_expired",
		overdueCount:      prefix + ".worker.overdue",
		failure:           prefix + ".worker.error",
		requeueReason:     prefix + ".worker.requeue_reason",
		lastReceive:       prefix + ".worker.last_receive",
	}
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

// markJob sends a short span at once.
func (l *Loop[M]) markJob(ctx context.Context, name, flag string, m M) {
	attrs := append([]attribute.KeyValue{attribute.String(l.names.service, l.service), attribute.Bool(flag, true)}, l.jobAttrs(m.JobRef())...)
	_, span := l.tracer.Start(ctx, name, trace.WithAttributes(append(attrs, l.codec.Attributes(m)...)...))
	span.End()
}

func (l *Loop[M]) jobAttrs(ref Ref) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String(l.names.jobKind, ref.Kind), attribute.String(l.names.jobID, ref.ID)}
}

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
