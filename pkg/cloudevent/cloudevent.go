// Package cloudevent writes and reads events in the JSON format of CloudEvents 1.0. It is optional.
package cloudevent

import (
	"github.com/sasaron/gobworker/internal/cloudevent"
	"github.com/sasaron/gobworker/pkg/gobworker"
)

// Event is a CloudEvent whose data is a JSON value. It is a gobworker.Identified.
type Event = cloudevent.Event

// Encode writes e as a queue body.
func Encode(e Event) ([]byte, error) { return cloudevent.Encode(e) }

// Decode reads a queue body for Codec.Decode; its error wraps ErrUnreadable or ErrInvalid.
func Decode[M gobworker.Message](body []byte) (gobworker.Envelope[M], error) {
	return cloudevent.Decode[M](body)
}
