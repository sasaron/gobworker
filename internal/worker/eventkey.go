package worker

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
)

// Identified is an event value that tells which event it is. The source and the ID together are
// unique per event, and an event sent again keeps both. A Codec's Envelope.Value implements it to
// let subscribers call EventKey, whatever the message format.
type Identified interface {
	// EventSource is the context the event happened in, such as the publishing service.
	EventSource() string
	// EventID identifies the event within its source.
	EventID() string
}

// EventKey returns the idempotency key of one subscriber for the event a subscriber was given:
// equal for every delivery of the event to that subscriber, and different for another event or
// another subscriber. The subscriber stores it with its own writes, in one transaction, and skips
// an event whose key is stored. The library stores nothing.
//
// ok is false, without an error, for a value that is not Identified: the application then makes
// its own key. An empty source, ID or subscriber is an error.
//
// The key is the SHA-256, in lowercase hexadecimal, of the source, the ID and the subscriber, each
// after its length in bytes as a 64-bit big-endian integer. Stored keys depend on it, so it does
// not change.
func EventKey(value any, subscriber string) (key string, ok bool, err error) {
	e, ok := value.(Identified)
	if !ok {
		return "", false, nil
	}
	var b []byte
	for _, p := range [...]struct{ name, value string }{{"source", e.EventSource()}, {"ID", e.EventID()}, {"subscriber", subscriber}} {
		if p.value == "" {
			return "", true, fmt.Errorf("gobworker: event key without %s", p.name)
		}
		// The length keeps "ab" and "c" apart from "a" and "bc", whatever the parts contain.
		b = binary.BigEndian.AppendUint64(b, uint64(len(p.value)))
		b = append(b, p.value...)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), true, nil
}
