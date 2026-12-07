package memqueue_test

import (
	"testing"

	"github.com/sasaron/gobworker/internal/memqueue"
	"github.com/sasaron/gobworker/internal/queuetest"
	"github.com/sasaron/gobworker/internal/worker"
)

func TestQueue_Conformance(t *testing.T) {
	queuetest.Run(t, func(_ *testing.T, maxReceives int) worker.Queue {
		return memqueue.New(memqueue.Options{Limits: worker.QueueLimits{MaxReceives: maxReceives}})
	})
}

// Tests read Dead to tell a message the queue gave up from one that is only hidden.
func TestQueue_ReceivedMaxReceivesTimes_MarkedDead(t *testing.T) {
	q := memqueue.New(memqueue.Options{Limits: worker.QueueLimits{MaxReceives: 2}})
	if err := q.Send(t.Context(), []byte("body"), 0); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		r, ok, err := q.Receive(t.Context(), 0)
		if err != nil || !ok {
			t.Fatalf("Receive() = %v, %v, want a message", ok, err)
		}
		if err := q.ChangeVisibility(t.Context(), r, 0); err != nil {
			t.Fatal(err)
		}
	}

	if _, ok, _ := q.Receive(t.Context(), 0); ok {
		t.Fatal("received a third time")
	}
	if m := q.Messages()[0]; !m.Dead || m.Deleted || m.ReceiveCount != 2 {
		t.Errorf("message = %+v, want dead, not deleted, received 2 times", m)
	}
}

func TestQueue_NoReceiveLimit_ReceivedBeyondAnyCount(t *testing.T) {
	q := memqueue.New(memqueue.Options{})
	if err := q.Send(t.Context(), []byte("body"), 0); err != nil {
		t.Fatal(err)
	}
	var last worker.Received
	for range 50 {
		r, ok, err := q.Receive(t.Context(), 0)
		if err != nil || !ok {
			t.Fatalf("Receive() = %v, %v, want a message", ok, err)
		}
		if err := q.ChangeVisibility(t.Context(), r, 0); err != nil {
			t.Fatal(err)
		}
		last = r
	}

	if last.ReceiveCount != 50 || q.Messages()[0].Dead {
		t.Errorf("last receive count = %d, dead = %v, want 50 and not dead", last.ReceiveCount, q.Messages()[0].Dead)
	}
}
