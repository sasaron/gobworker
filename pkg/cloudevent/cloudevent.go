// Package cloudevent writes and reads events in the JSON format of CloudEvents 1.0, and derives
// the idempotency key of one subscriber for one event. It is optional: the loop reads no message
// format, and a Codec calls this package when publisher and subscribers agree on this one. The
// types here are aliases of the types in internal/cloudevent, which document their fields.
package cloudevent

import (
	"github.com/sasaron/gobworker/internal/cloudevent"
	"github.com/sasaron/gobworker/pkg/gobworker"
)

// Event is a CloudEvent whose data is a JSON value.
type Event = cloudevent.Event

// Encode writes e as a queue body. An event sent again must keep its ID, so that its subscribers
// derive the same key.
func Encode(e Event) ([]byte, error) { return cloudevent.Encode(e) }

// Decode reads a queue body for Codec.Decode: an event envelope with the type as Key and the Event
// as Value. The error wraps ErrUnreadable for a body that is not a CloudEvent of version 1.0, and
// ErrInvalid for one that is but lacks its id, source or type.
func Decode[M gobworker.Message](body []byte) (gobworker.Envelope[M], error) {
	return cloudevent.Decode[M](body)
}

// Key returns the idempotency key of one subscriber for one event, which the subscriber stores
// with its own writes in one transaction. The library stores nothing.
func Key(source, id, subscriber string) (string, error) {
	return cloudevent.Key(source, id, subscriber)
}
