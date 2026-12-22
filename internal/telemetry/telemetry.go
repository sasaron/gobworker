// Package telemetry names the metrics, the span attributes and their values, and creates the metrics.
package telemetry

import (
	"errors"

	"go.opentelemetry.io/otel/metric"
)

// Scope is the instrumentation scope of the tracer and the meter.
const Scope = "github.com/sasaron/gobworker"

// Names are the metric and span attribute names under the configured prefix.
type Names struct {
	Discarded, Redelivered, Service, Queue, EventType, ReceiveCount, Outcome string
	JobKind, JobID, JobStatus, LeaseExpired, Overdue                         string
	HandleDuration, JobDuration, LeaseExpiredCount, OverdueCount             string
	Failure, RequeueReason, LastReceive                                      string
}

// The values of the failure and requeue reason attributes. Dashboards read them, so tests fix them.
const (
	FailHandler     = "handler"
	FailPermanent   = "permanent"
	FailPanic       = "panic"
	FailNotTerminal = "not_terminal"
	FailStore       = "store"
	FailSubscriber  = "subscriber"
	FailUnreadable  = "unreadable"
	FailNoHandler   = "no_handler"
	FailInvalid     = "invalid"
	FailTakenOver   = "taken_over"

	RequeueLater     = "later"
	RequeueLeaseHeld = "lease_held"
	RequeueReleased  = "released"
	RequeueBackoff   = "backoff"
	RequeueCanceling = "canceling"
)

// The OpenTelemetry messaging conventions of v1.45.0. They are in development and have renamed
// attributes between releases, so the names are written out here and fixed by tests.
const (
	SemSystem          = "messaging.system.name"
	SemOperationName   = "messaging.operation.name"
	SemOperationType   = "messaging.operation.type"
	SemDestination     = "messaging.destination.name"
	SemMessageID       = "messaging.message.id"
	SemErrorType       = "error.type"
	SemProcessDuration = "messaging.process.duration"
	SemConsumed        = "messaging.client.consumed.messages"
	SemProcess         = "process"
)

var semBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Jobs run for hours, so the buckets reach past the default timeout of six.
var (
	handleBuckets = []float64{0.01, 0.1, 1, 10, 60, 300, 900, 3600, 10800, 21600, 43200}
	jobBuckets    = []float64{1, 10, 60, 300, 900, 3600, 10800, 21600, 43200, 86400}
)

// Instruments are the loop's metrics. ProcessDuration and Consumed are nil without Options.Semconv.
type Instruments struct {
	Discarded, Redelivered, LeaseExpired, Overdue, Consumed metric.Int64Counter
	HandleDuration, JobDuration, ProcessDuration            metric.Float64Histogram
}

// NewInstruments creates the metrics under the names n.
func NewInstruments(meter metric.Meter, n Names, semconv bool) (Instruments, error) {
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
	ins := Instruments{
		Discarded:      counter(n.Discarded, "{message}", "Messages deleted because their content was invalid"),
		Redelivered:    counter(n.Redelivered, "{message}", "Messages handled and deleted on their second or later receive"),
		LeaseExpired:   counter(n.LeaseExpiredCount, "{job}", "Takeovers of a job whose lease ran out unreleased"),
		Overdue:        counter(n.OverdueCount, "{job}", "Takes of a job that ran past its timeout"),
		HandleDuration: histogram(n.HandleDuration, "Time from receiving a message to settling it", handleBuckets),
		JobDuration:    histogram(n.JobDuration, "Time from a job's first take to its end", jobBuckets),
	}
	if semconv {
		ins.ProcessDuration = histogram(SemProcessDuration, "Duration of processing operation.", semBuckets)
		ins.Consumed = counter(SemConsumed, "{message}", "Number of messages that were delivered to the application.")
	}
	return ins, errors.Join(errs...)
}

// NewNames puts the names under prefix.
func NewNames(prefix string) Names {
	return Names{
		Discarded:    prefix + ".worker.discarded",
		Redelivered:  prefix + ".worker.redelivered",
		Service:      prefix + ".worker.service",
		Queue:        prefix + ".worker.queue",
		EventType:    prefix + ".worker.event_type",
		ReceiveCount: prefix + ".worker.receive_count",
		Outcome:      prefix + ".worker.outcome",
		JobKind:      prefix + ".job.kind",
		JobID:        prefix + ".job.id",
		JobStatus:    prefix + ".job.status",
		LeaseExpired: prefix + ".job.lease_expired",
		Overdue:      prefix + ".job.overdue",

		HandleDuration:    prefix + ".worker.handle.duration",
		JobDuration:       prefix + ".job.duration",
		LeaseExpiredCount: prefix + ".worker.lease_expired",
		OverdueCount:      prefix + ".worker.overdue",
		Failure:           prefix + ".worker.error",
		RequeueReason:     prefix + ".worker.requeue_reason",
		LastReceive:       prefix + ".worker.last_receive",
	}
}
