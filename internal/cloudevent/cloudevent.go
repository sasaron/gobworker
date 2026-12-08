// Package cloudevent writes and reads events in the JSON format of CloudEvents 1.0, and derives
// the idempotency key of one subscriber for one event. The loop does not need it: a Codec calls it
// when publisher and subscribers agree on this format.
package cloudevent

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"strings"
	"unicode/utf8"

	"github.com/sasaron/gobworker/internal/worker"
)

// The specversion attribute names the major and minor version only.
const specVersion = "1.0"

// Event is a CloudEvent whose data is a JSON value.
type Event struct {
	// ID identifies the event within Source. An event sent again must keep its ID.
	ID string
	// Source is the context the event happened in, a URI-reference.
	Source string
	// Type names the kind of occurrence.
	Type string
	// DataContentType is the media type of Data. Empty means application/json.
	DataContentType string
	// Data is the data member as it stands in the body, nil without one. Under a DataContentType
	// that is not JSON, it is a JSON string holding the content.
	Data json.RawMessage
}

// body fixes the order of the members Encode writes.
type body struct {
	SpecVersion     string          `json:"specversion"`
	ID              string          `json:"id"`
	Source          string          `json:"source"`
	Type            string          `json:"type"`
	DataContentType string          `json:"datacontenttype,omitempty"`
	Data            json.RawMessage `json:"data,omitempty"`
}

// Encode writes e as a structured-mode queue body. It rejects an empty ID, Source or Type, a
// control character or noncharacter in one of them, a DataContentType that is not a media type,
// and Data that is not JSON or, under a DataContentType that is not JSON, not a JSON string.
func Encode(e Event) ([]byte, error) {
	for _, a := range [...]struct{ name, value string }{{"id", e.ID}, {"source", e.Source}, {"type", e.Type}} {
		if a.value == "" {
			return nil, fmt.Errorf("cloudevent: no %s", a.name)
		}
		if !allowed(a.value) {
			return nil, fmt.Errorf("cloudevent: %s %q has a character CloudEvents does not allow", a.name, a.value)
		}
	}
	if err := checkData(e); err != nil {
		return nil, err
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	// The escapes &, < and > would only obscure a source such as a URL with a query.
	enc.SetEscapeHTML(false)
	if err := enc.Encode(body{specVersion, e.ID, e.Source, e.Type, e.DataContentType, e.Data}); err != nil {
		return nil, fmt.Errorf("cloudevent: %w", err)
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// allowed reports whether s is a CloudEvents String: no control character and no noncharacter.
func allowed(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		control := r <= 0x1F || (r >= 0x7F && r <= 0x9F)
		noncharacter := (r >= 0xFDD0 && r <= 0xFDEF) || r&0xFFFE == 0xFFFE
		if control || noncharacter {
			return false
		}
	}
	return true
}

func checkData(e Event) error {
	isJSON := true
	if e.DataContentType != "" {
		media, _, err := mime.ParseMediaType(e.DataContentType)
		_, subtype, found := strings.Cut(media, "/")
		if err != nil || !found {
			return fmt.Errorf("cloudevent: datacontenttype %q is not a media type", e.DataContentType)
		}
		isJSON = subtype == "json" || strings.HasSuffix(subtype, "+json")
	}
	switch {
	case len(e.Data) == 0:
		return nil
	case !json.Valid(e.Data):
		return errors.New("cloudevent: data is not JSON")
	case !isJSON && !bytes.HasPrefix(bytes.TrimLeft(e.Data, " \t\r\n"), []byte(`"`)):
		return fmt.Errorf("cloudevent: data under datacontenttype %q is not a JSON string", e.DataContentType)
	}
	return nil
}

// Decode reads a structured-mode queue body for Codec.Decode. The envelope is an event with the
// id as ID, the type as Type and as Key, and the Event as Value, so that a subscriber has the
// source and the id for Key. A caller that routes by source sets its own Key.
//
// The error wraps ErrUnreadable for a body that is not a CloudEvent of version 1.0: one that is
// not a JSON object, or whose specversion is absent, null, not a string or not "1.0". A job body
// passed by mistake and an Amazon SNS notification are among these, and the loop keeps them. It
// also wraps ErrUnreadable for binary data (data_base64), which Event does not hold. For a body
// with specversion "1.0" it wraps ErrInvalid when the id, source or type is absent, null, empty
// or not a string. With either error the envelope still has the ID and Type that were read.
func Decode[M worker.Message](body []byte) (worker.Envelope[M], error) {
	e, err := parse(body)
	if err != nil {
		return worker.Envelope[M]{ID: e.ID, Type: e.Type}, err
	}
	return worker.Envelope[M]{Kind: worker.EventEnvelope, ID: e.ID, Type: e.Type, Key: e.Type, Value: e}, nil
}

func parse(body []byte) (Event, error) {
	// A map matches member names exactly; a struct would also take "ID" for id.
	var members map[string]json.RawMessage
	if err := json.Unmarshal(body, &members); err != nil {
		return Event{}, fmt.Errorf("%w: body is not a JSON object: %w", worker.ErrUnreadable, err)
	}
	if members == nil {
		return Event{}, fmt.Errorf("%w: body is not a JSON object", worker.ErrUnreadable)
	}
	version, versionErr := attribute(members, "specversion", false)
	var e Event
	var errs [4]error
	e.ID, errs[0] = attribute(members, "id", true)
	e.Source, errs[1] = attribute(members, "source", true)
	e.Type, errs[2] = attribute(members, "type", true)
	e.DataContentType, errs[3] = attribute(members, "datacontenttype", false)
	switch {
	// Without a specversion nothing says the body is a CloudEvent, so it is kept, not deleted.
	case versionErr != nil || version == "":
		return e, fmt.Errorf("%w: body has no CloudEvents specversion", worker.ErrUnreadable)
	case version != specVersion:
		return e, fmt.Errorf("%w: CloudEvents specversion %q, not %q", worker.ErrUnreadable, version, specVersion)
	}
	for _, err := range errs {
		if err != nil {
			return e, err
		}
	}
	_, hasData := members["data"]
	switch encoded := string(members["data_base64"]); {
	case encoded == "" || encoded == "null":
	case hasData:
		return e, fmt.Errorf("%w: CloudEvent has both data and data_base64", worker.ErrInvalid)
	default:
		return e, fmt.Errorf("%w: CloudEvent has binary data (data_base64)", worker.ErrUnreadable)
	}
	e.Data = members["data"]
	return e, nil
}

// attribute reads a string attribute. A null is an unset attribute, as the JSON format says.
func attribute(members map[string]json.RawMessage, name string, required bool) (string, error) {
	var s *string
	if raw, ok := members[name]; ok {
		if err := json.Unmarshal(raw, &s); err != nil {
			return "", fmt.Errorf("%w: CloudEvent attribute %s is not a string", worker.ErrInvalid, name)
		}
	}
	switch {
	case s != nil && *s != "":
		return *s, nil
	case required:
		return "", fmt.Errorf("%w: CloudEvent has no %s", worker.ErrInvalid, name)
	}
	return "", nil
}

// Key returns the idempotency key of one subscriber for one event: equal for every delivery of
// the event to that subscriber, and different for another event or another subscriber. The
// subscriber stores it with its own writes, in one transaction, and skips an event whose key is
// stored. The library stores nothing.
//
// The key is the SHA-256, in lowercase hexadecimal, of source, id and subscriber, each after its
// length in bytes as a 64-bit big-endian integer. Stored keys depend on it, so it does not change.
// An empty source, id or subscriber is rejected.
func Key(source, id, subscriber string) (string, error) {
	var b []byte
	for _, p := range [...]struct{ name, value string }{{"source", source}, {"id", id}, {"subscriber", subscriber}} {
		if p.value == "" {
			return "", fmt.Errorf("cloudevent: key without %s", p.name)
		}
		// The length keeps "ab" and "c" apart from "a" and "bc", whatever the parts contain.
		b = binary.BigEndian.AppendUint64(b, uint64(len(p.value)))
		b = append(b, p.value...)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
