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

func (itemCodec) Fields(msg) (map[string]string, []byte, error) { return nil, nil, nil }

func (itemCodec) Restore(ref gobworker.Ref, _ map[string]string, _ []byte) (msg, error) {
	return msg{ID: ref.ID, Kind: ref.Kind}, nil
}

// A job sent to an in-memory queue runs to the end through the public packages.
func TestLoop_JobOnMemoryDrivers_Succeeds(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC) }
	q := memqueue.New(memqueue.Options{Now: now})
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
	loop, err := gobworker.New(gobworker.Deps[msg]{
		Service:   "reports",
		Queues:    []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: []*gobworker.Registry[msg]{reg}}},
		OpenQueue: func(context.Context, string) (gobworker.Queue, error) { return q, nil },
		Store:     items,
		Codec:     codec{},
		Now:       now,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err = loop.Once(t.Context()); err != nil {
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

type itemChanged struct{ Item string }

func (itemChanged) EventSource() string { return "inventory" }

func (e itemChanged) EventID() string { return e.Item + "-changed" }

var _ gobworker.Identified = itemChanged{}

func TestEventKey_OwnEventType_KeyOfSourceIDAndSubscriber(t *testing.T) {
	got, ok, err := gobworker.EventKey(itemChanged{Item: "item-7"}, "search-index")

	if want := "90dd9aa31881727691e8c4fb2b14244eb4374e43d0d9cd706e6828a2c811571c"; err != nil || !ok || got != want {
		t.Errorf("EventKey() = %s, %v, %v, want %s", got, ok, err, want)
	}
}

type byItem struct{ itemChanged }

func (e byItem) EventID() string { return e.Item }

func TestEventKey_WrapperOverridingEventID_KeyOfTheWrappersID(t *testing.T) {
	got, ok, err := gobworker.EventKey(byItem{itemChanged{Item: "item-7"}}, "search-index")

	if want := "dc46483764e03ca6f1af4e5cc27590c18367c51c0163b6e2e83acf27c91a92c9"; err != nil || !ok || got != want {
		t.Errorf("EventKey() = %s, %v, %v, want %s", got, ok, err, want)
	}
}

func TestStatusTerminal_EachStatus_TrueOnlyForEnded(t *testing.T) {
	want := map[gobworker.Status]bool{
		gobworker.StatusRunning:    false,
		gobworker.StatusCanceling:  false,
		gobworker.StatusFinalizing: false,
		gobworker.StatusSucceeded:  true,
		gobworker.StatusFailed:     true,
		gobworker.StatusCanceled:   true,
		"":                         false,
	}
	for s, w := range want {
		if got := s.Terminal(); got != w {
			t.Errorf("Status(%q).Terminal() = %v, want %v", s, got, w)
		}
	}
}
