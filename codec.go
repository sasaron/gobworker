package gobworker

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// Codec translates between queue bodies and the user's messages, and adds the user's context and
// span attributes. One codec serves one service, and the loop's workers call it concurrently. A service with scheduled tasks or reruns also needs
// a RunCodec.
type Codec[M Message] interface {
	// Decode reads one queue body. It returns an error wrapping ErrUnreadable for a body it can't read
	// (the loop keeps it) and ErrInvalid for a readable but wrong one (the loop counts and deletes it).
	// With either error it may still fill ID, Type, Log and Attributes for the logs and the span.
	// A job's Ref must have an ID without '#' and a kind; the loop treats one without as ErrInvalid.
	// Stores also need a partition, and fail the take without one.
	Decode(body []byte) (Envelope[M], error)
	// Encode writes the job request for m, as the loop, Trigger and Rerun send it.
	Encode(service string, m M) ([]byte, error)
	// Context returns the handler context of a job, as with the job's tenant and actor.
	Context(ctx context.Context, m M) context.Context
	// Attributes are span attributes for a job, as with its tenant.
	Attributes(m M) []attribute.KeyValue
}

// RunCodec builds the jobs the library starts itself: the trigger and the units of a scheduled task,
// and a rerun. The loop needs it when a registry lists periods; Trigger and Rerun always need it.
type RunCodec[M Message] interface {
	// Scheduled returns the job of one unit of a long scheduled task, from the unit's message.
	Scheduled(unit M, jobID, kind, schedule string) M
	// Trigger returns the job that runs a scheduled task once, carrying the scheduled time as Trigger formats it with Options.
	Trigger(jobID, kind, schedule, scheduledAt string) (M, error)
	// ScheduledAt reads back the scheduled time that Trigger put in the message.
	ScheduledAt(m M) (string, error)
	// Rerun returns m under a new job ID.
	Rerun(m M, jobID string) M
}

// Fields are what a store keeps of a message besides its Ref. Meta keys must not collide with the
// store's own attribute names.
type Fields struct {
	// Meta are string attributes, such as who requested the job.
	Meta map[string]string
	// Payload is the rest of the message.
	Payload []byte
}

// ItemCodec turns messages into stored fields and back. Restore must accept a Ref with an empty
// Kind and empty Fields: that is an item canceled before it was taken.
type ItemCodec[M Message] interface {
	// Fields are what the store keeps of m besides its Ref.
	Fields(m M) (Fields, error)
	// Restore builds the message from a stored Ref and Fields.
	Restore(ref Ref, f Fields) (M, error)
}

// IDs derives job IDs. Each must be a pure function of its arguments, so that a second request for
// the same run gets the same ID and the loop drops it on the terminal item.
type IDs interface {
	// Scheduled is the job of one unit of a long scheduled task. key tells units of one run apart and may be empty.
	// In every method, at is the scheduled time in Options.Location.
	Scheduled(service, kind, schedule string, at time.Time, key string) string
	// Trigger is the job that runs a scheduled task at its scheduled time. Attempt 0 is the regular run.
	Trigger(service, schedule string, at time.Time, attempt int) string
	// Rerun is the job that reruns a failed job.
	Rerun(service, jobID string) string
}

// EnvelopeKind tells what a decoded body carries.
type EnvelopeKind uint8

const (
	// JobEnvelope is a job request; Job is set.
	JobEnvelope EnvelopeKind = iota + 1
	// EventEnvelope is an event; Key routes it and Value goes to the subscriber.
	EventEnvelope
	// DropEnvelope is a notice to delete without handling, such as a test notification.
	DropEnvelope
)

// Envelope is a decoded queue body.
type Envelope[M Message] struct {
	// Kind tells which of Job and Key is set.
	Kind EnvelopeKind
	// ID is logged as event_id.
	ID string
	// Type is logged as event_type and labels spans and metrics.
	Type string
	// Log is added to every log line about this message.
	Log []slog.Attr
	// Attributes are added to the message's span, as with the sender's tenant.
	Attributes []attribute.KeyValue
	// Job is the job of a JobEnvelope.
	Job M
	// Key is looked up among exact subscriptions first, then among prefix subscriptions.
	Key string
	// Value is what the subscriber of an EventEnvelope gets.
	Value any
}
