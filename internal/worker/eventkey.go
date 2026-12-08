package worker

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
)

// Identified is an event value that names its source and its ID, which together identify the event.
type Identified interface {
	// EventSource is the context the event happened in, such as the publishing service.
	EventSource() string
	// EventID identifies the event within its source.
	EventID() string
}

// EventKey returns a subscriber's key for an Identified event value; ok is false for any other value.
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
