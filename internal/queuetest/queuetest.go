// Package queuetest runs the same cases on every queue driver.
package queuetest

import (
	"testing"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

const (
	limit = 3
	body  = "body-1"
	wait  = time.Second
)

type fixture struct {
	t     *testing.T
	queue worker.Queue
}

// Run runs every case on queues from newQueue, which give a message up after maxReceives receives.
func Run(t *testing.T, newQueue func(t *testing.T, maxReceives int) worker.Queue) {
	t.Helper()
	for name, fn := range map[string]func(*fixture){
		"receive counts from one":             receiveCountsFromOne,
		"shown again with the next count":     shownAgain,
		"delete removes the message":          deleteRemoves,
		"requeue starts the count over":       requeueStartsOver,
		"send rejects a delay over the limit": sendOverMaxDelay,
		"limits report the receive limit":     limitsReport,
		"given up after the receive limit":    givenUp,
		"deleted on the last receive":         deletedOnLastReceive,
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

func (f *fixture) receive() worker.Received {
	f.t.Helper()
	r, ok, err := f.queue.Receive(f.t.Context(), wait)
	if err != nil || !ok {
		f.t.Fatalf("Receive() = %v, %v, want a message", ok, err)
	}
	return r
}

// empty does not wait, so a driver also checks where a given-up message went.
func (f *fixture) empty() {
	f.t.Helper()
	r, ok, err := f.queue.Receive(f.t.Context(), 0)
	if err != nil || ok {
		f.t.Fatalf("Receive() = %+v, %v, %v, want no message", r, ok, err)
	}
}

func (f *fixture) show(r worker.Received) {
	f.t.Helper()
	if err := f.queue.ChangeVisibility(f.t.Context(), r, 0); err != nil {
		f.t.Fatalf("ChangeVisibility() error = %v", err)
	}
}

func receiveCountsFromOne(f *fixture) {
	f.send()
	r := f.receive()
	if r.ReceiveCount != 1 || string(r.Body) != body || r.ID == "" || r.Handle == "" {
		f.t.Errorf("received %+v, want count 1, the body, an ID and a handle", r)
	}
}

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

func sendOverMaxDelay(f *fixture) {
	longest := f.queue.Limits().MaxDelay
	if longest == 0 {
		f.t.Skip("the queue bounds no delay")
	}
	if err := f.queue.Send(f.t.Context(), []byte(body), longest+time.Second); err == nil {
		f.t.Error("Send() over the maximum delay succeeded")
	}
}

func limitsReport(f *fixture) {
	if got := f.queue.Limits().MaxReceives; got != limit {
		f.t.Errorf("Limits().MaxReceives = %d, want %d", got, limit)
	}
}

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
