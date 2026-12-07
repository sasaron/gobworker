// Package queuetest checks that a queue driver behaves as the loop relies on. Each driver runs the
// same cases.
package queuetest

import (
	"testing"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

// limit is the receive limit the cases ask for.
const limit = 3

// body is what every case sends.
const body = "body-1"

// wait is long enough for a queue that polls to return a message it holds. A queue that holds one
// returns before it.
const wait = time.Second

type fixture struct {
	t     *testing.T
	queue worker.Queue
}

// Run runs every case on a queue from newQueue. newQueue returns an empty queue that gives a
// message up after maxReceives receives, or never when maxReceives is zero.
func Run(t *testing.T, newQueue func(t *testing.T, maxReceives int) worker.Queue) {
	t.Helper()
	for name, fn := range map[string]func(*fixture){
		"receive counts from one":          receiveCountsFromOne,
		"shown again with the next count":  shownAgain,
		"delete removes the message":       deleteRemoves,
		"requeue starts the count over":    requeueStartsOver,
		"limits report the receive limit":  limitsReport,
		"given up after the receive limit": givenUp,
		"deleted on the last receive":      deletedOnLastReceive,
	} {
		t.Run(name, func(t *testing.T) { fn(&fixture{t: t, queue: newQueue(t, limit)}) })
	}
	t.Run("limits report no receive limit", func(t *testing.T) {
		if got := newQueue(t, 0).Limits().MaxReceives; got != 0 {
			t.Errorf("Limits().MaxReceives = %d, want 0", got)
		}
	})
}

func (f *fixture) send() {
	f.t.Helper()
	if err := f.queue.Send(f.t.Context(), []byte(body), 0); err != nil {
		f.t.Fatalf("Send() error = %v", err)
	}
}

// receive expects a message.
func (f *fixture) receive() worker.Received {
	f.t.Helper()
	r, ok, err := f.queue.Receive(f.t.Context(), wait)
	if err != nil || !ok {
		f.t.Fatalf("Receive() = %v, %v, want a message", ok, err)
	}
	return r
}

// empty expects no message. It does not wait, so on a queue that polls it can pass by missing one;
// drivers add a check of where the message went.
func (f *fixture) empty() {
	f.t.Helper()
	r, ok, err := f.queue.Receive(f.t.Context(), 0)
	if err != nil || ok {
		f.t.Fatalf("Receive() = %+v, %v, %v, want no message", r, ok, err)
	}
}

// show makes a received message receivable again at once.
func (f *fixture) show(r worker.Received) {
	f.t.Helper()
	if err := f.queue.ChangeVisibility(f.t.Context(), r, 0); err != nil {
		f.t.Fatalf("ChangeVisibility() error = %v", err)
	}
}

// The loop reads ReceiveCount 1 as a first delivery: redelivered counts from 2.
func receiveCountsFromOne(f *fixture) {
	f.send()
	r := f.receive()
	if r.ReceiveCount != 1 || string(r.Body) != body || r.ID == "" || r.Handle == "" {
		f.t.Errorf("received %+v, want count 1, the body, an ID and a handle", r)
	}
}

// The redelivery visibility doubles by this count.
func shownAgain(f *fixture) {
	f.send()
	f.show(f.receive())
	if r := f.receive(); r.ReceiveCount != 2 || string(r.Body) != body {
		f.t.Errorf("received again %+v, want count 2 and the body", r)
	}
}

func deleteRemoves(f *fixture) {
	f.send()
	if err := f.queue.Delete(f.t.Context(), f.receive()); err != nil {
		f.t.Fatalf("Delete() error = %v", err)
	}
	f.empty()
}

// A requeue is a new message, so a subscriber that asks to be called later never uses up receives.
func requeueStartsOver(f *fixture) {
	f.send()
	f.show(f.receive())
	if err := f.queue.Requeue(f.t.Context(), f.receive(), 0); err != nil {
		f.t.Fatalf("Requeue() error = %v", err)
	}
	r := f.receive()
	if r.ReceiveCount != 1 || string(r.Body) != body {
		f.t.Errorf("requeued %+v, want count 1 and the body", r)
	}
	if err := f.queue.Delete(f.t.Context(), r); err != nil {
		f.t.Fatalf("Delete() error = %v", err)
	}
	f.empty()
}

func limitsReport(f *fixture) {
	if got := f.queue.Limits().MaxReceives; got != limit {
		f.t.Errorf("Limits().MaxReceives = %d, want %d", got, limit)
	}
}

// The receive whose count equals the limit is the last one.
func givenUp(f *fixture) {
	f.send()
	for want := 1; want <= limit; want++ {
		r := f.receive()
		if r.ReceiveCount != want {
			f.t.Fatalf("receive count = %d, want %d", r.ReceiveCount, want)
		}
		f.show(r)
	}
	f.empty()
}

func deletedOnLastReceive(f *fixture) {
	f.send()
	for range limit - 1 {
		f.show(f.receive())
	}
	if err := f.queue.Delete(f.t.Context(), f.receive()); err != nil {
		f.t.Fatalf("Delete() error = %v", err)
	}
	f.empty()
}
