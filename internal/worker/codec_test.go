package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/sasaron/gobworker/internal/job"
)

// msg is the test message. Tenant is the partition.
//
//declscope:shared
type msg struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"`
	Tenant  string `json:"tenant"`
	Actor   string `json:"actor"`
	Payload string `json:"payload,omitempty"`
}

func (m msg) JobRef() job.Ref {
	return job.Ref{Partition: m.Tenant, ID: m.ID, Kind: m.Kind}
}

// record is the test wire format. A record whose type is "<service>.job" carries a job.
type record struct {
	ID         string            `json:"id,omitempty"`
	Type       string            `json:"type,omitempty"`
	Tenant     string            `json:"tenant,omitempty"`
	Body       json.RawMessage   `json:"body,omitempty"`
	Source     string            `json:"source,omitempty"`
	DetailType string            `json:"detailType,omitempty"`
	Detail     map[string]string `json:"detail,omitempty"`
}

// event is what subscribers get.
//
//declscope:shared
type event struct {
	ID     string
	Tenant string
	Body   map[string]string
}

//declscope:shared
type codec struct{ service string }

type ctxKey string

func (c codec) Decode(body []byte) (job.Envelope[msg], error) {
	var r record
	if err := json.Unmarshal(body, &r); err != nil {
		return job.Envelope[msg]{}, fmt.Errorf("%w: %w", job.ErrUnreadable, err)
	}
	switch {
	case r.Source != "":
		if r.ID == "" || r.Detail == nil {
			return job.Envelope[msg]{}, fmt.Errorf("%w: partner event without id or detail", job.ErrUnreadable)
		}
		return job.Envelope[msg]{
			Kind: job.EventEnvelope, ID: r.ID, Type: r.DetailType, Key: r.Source,
			Log:   []slog.Attr{slog.String("event_source", r.Source)},
			Value: event{ID: r.ID, Body: r.Detail},
		}, nil
	case r.ID == "" || r.Type == "":
		return job.Envelope[msg]{}, fmt.Errorf("%w: record without id or type", job.ErrUnreadable)
	}
	env := job.Envelope[msg]{ID: r.ID, Type: r.Type, Attributes: []attribute.KeyValue{attribute.String("tenant", r.Tenant)}}
	if r.Type != c.service+".job" {
		var b map[string]string
		if err := json.Unmarshal(r.Body, &b); err != nil {
			return env, fmt.Errorf("%w: %w", job.ErrUnreadable, err)
		}
		env.Kind, env.Key, env.Value = job.EventEnvelope, r.Type, event{ID: r.ID, Tenant: r.Tenant, Body: b}
		return env, nil
	}
	dec := json.NewDecoder(strings.NewReader(string(r.Body)))
	dec.DisallowUnknownFields()
	var m msg
	if err := dec.Decode(&m); err != nil {
		return env, fmt.Errorf("%w: %w", job.ErrUnreadable, err)
	}
	if err := validate(m); err != nil {
		return env, err
	}
	if m.Tenant != r.Tenant {
		env.Log = []slog.Attr{slog.String("source_tenant", r.Tenant)}
		return env, fmt.Errorf("%w: sender %q differs from job tenant %q", job.ErrInvalid, r.Tenant, m.Tenant)
	}
	env.Kind, env.Job = job.JobEnvelope, m
	return env, nil
}

func validate(m msg) error {
	switch {
	case m.ID == "" || strings.Contains(m.ID, "#"):
		return fmt.Errorf("%w: job ID %q", job.ErrInvalid, m.ID)
	case m.Kind == "":
		return fmt.Errorf("%w: empty kind", job.ErrInvalid)
	case m.Actor == "":
		return fmt.Errorf("%w: empty actor", job.ErrInvalid)
	case m.Tenant == "":
		return fmt.Errorf("%w: tenant %q", job.ErrInvalid, m.Tenant)
	}
	return nil
}

func (c codec) Encode(service string, m msg) ([]byte, error) {
	return encode(service, m.ID, m)
}

// encode writes a record whose ID may differ from the job ID, as an outbox's does.
//
//declscope:shared
func encode(service, recordID string, m msg) ([]byte, error) {
	if err := validate(m); err != nil {
		return nil, err
	}
	body, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return json.Marshal(record{ID: recordID, Type: service + ".job", Tenant: m.Tenant, Body: body})
}

func (codec) Context(ctx context.Context, m msg) context.Context {
	return context.WithValue(context.WithValue(ctx, ctxKey("tenant"), m.Tenant), ctxKey("actor"), m.Actor)
}

func (codec) Attributes(m msg) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("tenant", m.Tenant)}
}

// runCodec builds trigger, unit and rerun jobs, with IDs that join the arguments, which keeps them
// pure and readable in tests. It is apart from codec so that codec shows a Codec needs none of these
// methods.
//
//declscope:shared
type runCodec struct{}

func (runCodec) Scheduled(u msg, service, kind, schedule string, at time.Time, key string) msg {
	u.ID, u.Kind, u.Actor = scheduledID(service, kind, schedule, at, key), kind, schedule
	return u
}

func (runCodec) Trigger(service, kind, schedule string, at time.Time, attempt int, scheduledAt string) (msg, error) {
	return msg{ID: triggerID(service, schedule, at, attempt), Kind: kind, Tenant: "GLOBAL", Actor: schedule, Payload: scheduledAt}, nil
}

func (runCodec) ScheduledAt(m msg) (string, error) {
	if m.Payload == "" {
		return "", errors.New("no scheduled time")
	}
	return m.Payload, nil
}

func (runCodec) Rerun(m msg, service string) msg {
	m.ID = rerunID(service, m.ID)
	return m
}

//declscope:shared
func scheduledID(service, kind, schedule string, at time.Time, key string) string {
	return strings.Join([]string{"scheduled", service, kind, schedule, at.UTC().Format(time.RFC3339), key}, "|")
}

//declscope:shared
func triggerID(service, schedule string, at time.Time, attempt int) string {
	parts := []string{"trigger", service, schedule, at.UTC().Format(time.RFC3339)}
	if attempt > 0 {
		parts = append(parts, strconv.Itoa(attempt))
	}
	return strings.Join(parts, "|")
}

//declscope:shared
func rerunID(service, jobID string) string { return "rerun|" + service + "|" + jobID }

// itemCodec keeps the actor as meta and the payload as bytes.
//
//declscope:shared
type itemCodec struct{}

func (itemCodec) Fields(m msg) (map[string]string, []byte, error) {
	return map[string]string{"actor": m.Actor}, []byte(m.Payload), nil
}

func (itemCodec) Restore(ref job.Ref, meta map[string]string, payload []byte) (msg, error) {
	return msg{ID: ref.ID, Kind: ref.Kind, Tenant: ref.Partition, Actor: meta["actor"], Payload: string(payload)}, nil
}

//declscope:shared
func fromContext(ctx context.Context, k string) string {
	v, _ := ctx.Value(ctxKey(k)).(string)
	return v
}
