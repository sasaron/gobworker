package gobworker_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/sasaron/gobworker/pkg/gobworker"
	"github.com/sasaron/gobworker/pkg/memqueue"
	"github.com/sasaron/gobworker/pkg/memstore"
)

type msg struct{ ID, Kind string }

func (m msg) JobRef() gobworker.Ref {
	return gobworker.Ref{Partition: "tenant-1", ID: m.ID, Kind: m.Kind}
}

// codec reads a body "<kind> <job ID>" as a job request.
type codec struct{}

func (codec) Decode(body []byte) (gobworker.Envelope[msg], error) {
	kind, id, ok := strings.Cut(string(body), " ")
	if !ok {
		return gobworker.Envelope[msg]{}, errors.New("no job ID")
	}
	return gobworker.Envelope[msg]{Kind: gobworker.JobEnvelope, ID: id, Type: kind, Job: msg{ID: id, Kind: kind}}, nil
}

func (codec) Encode(_ string, m msg) ([]byte, error) { return []byte(m.Kind + " " + m.ID), nil }

func (codec) Context(ctx context.Context, _ msg) context.Context { return ctx }

func (codec) Attributes(msg) []attribute.KeyValue { return nil }

type itemCodec struct{}

func (itemCodec) Fields(msg) (gobworker.Fields, error) { return gobworker.Fields{}, nil }

func (itemCodec) Restore(ref gobworker.Ref, _ gobworker.Fields) (msg, error) {
	return msg{ID: ref.ID, Kind: ref.Kind}, nil
}

type clock struct{ now time.Time }

func (c clock) Now() time.Time { return c.now }

// A job sent to an in-memory queue runs to the end through the public packages.
func TestLoop_JobOnMemoryDrivers_Succeeds(t *testing.T) {
	c := clock{now: time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)}
	q := memqueue.New(memqueue.Options{Clock: c})
	if err := q.Send(t.Context(), []byte("import job-1"), 0); err != nil {
		t.Fatal(err)
	}
	items := memstore.New[msg](itemCodec{})
	reg := gobworker.NewRegistry[msg]()
	err := reg.AddJob("import", gobworker.Spec[msg]{Handler: func(ctx context.Context, task *gobworker.Task[msg]) error {
		if err := task.Finalize(ctx); err != nil {
			return err
		}
		return task.Finish(ctx, "done")
	}})
	if err != nil {
		t.Fatal(err)
	}
	loop, err := gobworker.New(t.Context(), gobworker.Deps[msg]{
		Service:   "reports",
		Config:    gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: []*gobworker.Registry[msg]{reg}}}},
		OpenQueue: func(context.Context, string) (gobworker.Queue, error) { return q, nil },
		Store:     items,
		Codec:     codec{},
		Clock:     c,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := loop.Once(t.Context()); err != nil {
		t.Fatal(err)
	}

	it, err := items.Get(t.Context(), "tenant-1", "job-1")
	if err != nil {
		t.Fatal(err)
	}
	if it.Status != gobworker.StatusSucceeded || it.Result != "done" {
		t.Errorf("item = %s %q, want succeeded \"done\"", it.Status, it.Result)
	}
}
