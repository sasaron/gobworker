// Package memqueue is a queue in memory with delays, visibility timeouts and receive counts. It is
// for tests and local runs.
package memqueue

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

// Defaults match Amazon SQS, so a loop tested here clamps delays the same way.
const (
	DefaultVisibility     = 30 * time.Second
	DefaultMaxDelay       = 15 * time.Minute
	DefaultMaxVisibility  = 12 * time.Hour
	DefaultMaxReceiveWait = 20 * time.Second
	DefaultSystem         = "memqueue"
)

// Options configure a Queue. Zero fields take the defaults.
type Options struct {
	// Visibility is how long a received message stays hidden. At or below zero it is DefaultVisibility.
	Visibility time.Duration
	// Limits are returned by Queue.Limits. Zero is DefaultMaxDelay, DefaultMaxVisibility,
	// DefaultMaxReceiveWait and DefaultSystem.
	Limits worker.QueueLimits
	// Now decides when messages are visible; nil is time.Now. Waiting in Receive uses real timers.
	Now func() time.Time
}

// Message is a snapshot of one message. Deleted ones stay in the list.
type Message struct {
	// ID is also the receipt handle.
	ID string
	// Body is the body as sent.
	Body []byte
	// ReceiveCount is how many times the message was received.
	ReceiveCount int
	// SentAt is when it was sent, by the queue's clock.
	SentAt time.Time
	// VisibleAt is when it can next be received.
	VisibleAt time.Time
	// Deleted is set once the message is deleted.
	Deleted bool
	// Dead is set once the message was received Limits.MaxReceives times.
	Dead bool
}

// Queue is a worker.Queue in memory. It is safe for concurrent use.
type Queue struct {
	mu       sync.Mutex
	opts     Options
	messages []*Message
	notify   chan struct{}
}

// New returns an empty queue.
func New(o Options) *Queue {
	if o.Visibility <= 0 {
		o.Visibility = DefaultVisibility
	}
	if o.Limits == (worker.QueueLimits{}) {
		o.Limits = worker.QueueLimits{MaxDelay: DefaultMaxDelay, MaxVisibility: DefaultMaxVisibility, MaxReceiveWait: DefaultMaxReceiveWait, System: DefaultSystem}
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Queue{opts: o, notify: make(chan struct{})}
}

// Limits returns Options.Limits.
func (q *Queue) Limits() worker.QueueLimits { return q.opts.Limits }

// Messages returns all messages in the order they were sent.
func (q *Queue) Messages() []Message {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]Message, len(q.messages))
	for i, m := range q.messages {
		out[i] = *m
		out[i].Body = append([]byte(nil), m.Body...)
	}
	return out
}

// Send adds a message that becomes visible after delay. It rejects a delay over Limits.MaxDelay, as SQS does.
func (q *Queue) Send(_ context.Context, body []byte, delay time.Duration) error {
	if limit := q.opts.Limits.MaxDelay; limit > 0 && delay > limit {
		return fmt.Errorf("memqueue: delay %v is longer than %v", delay, limit)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.opts.Now()
	q.messages = append(q.messages, &Message{
		ID:        fmt.Sprintf("m-%d", len(q.messages)),
		Body:      append([]byte(nil), body...),
		SentAt:    now,
		VisibleAt: now.Add(max(delay, 0)),
	})
	close(q.notify)
	q.notify = make(chan struct{})
	return nil
}

// Receive returns the first visible message, waiting up to wait for one. The handle is the message ID.
func (q *Queue) Receive(ctx context.Context, wait time.Duration) (worker.Received, bool, error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		r, ok, notify := q.take()
		if ok {
			return r, true, nil
		}
		select {
		case <-ctx.Done():
			return worker.Received{}, false, ctx.Err()
		case <-timer.C:
			return worker.Received{}, false, nil
		case <-notify:
		}
	}
}

func (q *Queue) take() (worker.Received, bool, <-chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.opts.Now()
	for _, m := range q.messages {
		if m.Deleted || m.Dead || m.VisibleAt.After(now) {
			continue
		}
		if limit := q.opts.Limits.MaxReceives; limit > 0 && m.ReceiveCount >= limit {
			m.Dead = true
			continue
		}
		m.ReceiveCount++
		m.VisibleAt = now.Add(q.opts.Visibility)
		return worker.Received{ID: m.ID, Body: append([]byte(nil), m.Body...), Handle: m.ID, ReceiveCount: m.ReceiveCount}, true, nil
	}
	return worker.Received{}, false, q.notify
}

func (q *Queue) find(handle string) (*Message, error) {
	for _, m := range q.messages {
		if m.ID == handle && !m.Deleted {
			return m, nil
		}
	}
	return nil, fmt.Errorf("memqueue: no message %s", handle)
}

// Delete marks the message deleted.
func (q *Queue) Delete(_ context.Context, r worker.Received) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	m, err := q.find(r.Handle)
	if err != nil {
		return err
	}
	m.Deleted = true
	return nil
}

// ChangeVisibility hides the message for d from now.
func (q *Queue) ChangeVisibility(_ context.Context, r worker.Received, d time.Duration) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	m, err := q.find(r.Handle)
	if err != nil {
		return err
	}
	m.VisibleAt = q.opts.Now().Add(max(d, 0))
	return nil
}

// Requeue sends the body again after delay, then deletes the message.
func (q *Queue) Requeue(ctx context.Context, r worker.Received, delay time.Duration) error {
	if err := q.Send(ctx, r.Body, delay); err != nil {
		return err
	}
	return q.Delete(ctx, r)
}
