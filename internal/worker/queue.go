package worker

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Received is one received message. ID is for logs, not for deduplication.
type Received struct {
	// ID is the queue's message ID.
	ID string
	// Body is the message body.
	Body []byte
	// Handle identifies this receive for Delete and ChangeVisibility.
	Handle string
	// ReceiveCount counts receives from 1.
	ReceiveCount int
}

// QueueLimits are a queue driver's bounds. Zero means no bound.
type QueueLimits struct {
	// MaxDelay bounds a send's delay.
	MaxDelay time.Duration
	// MaxVisibility bounds a message's visibility.
	MaxVisibility time.Duration
	// MaxReceiveWait bounds how long one receive waits.
	MaxReceiveWait time.Duration
	// MaxReceives bounds how often a message is received before the queue gives it up.
	MaxReceives int
	// MaxReceivesUnknown says why the driver could not read MaxReceives, which is then zero.
	MaxReceivesUnknown string
	// System names the messaging system for Options.Semconv, as "aws.sqs".
	System string
}

// allows rejects options that ask for more than the queue does, and limits that contradict themselves.
func (l QueueLimits) allows(o Options) error {
	if l.MaxReceiveWait > 0 && o.ReceiveWait > l.MaxReceiveWait {
		return fmt.Errorf("receive wait %v is longer than the queue's maximum %v", o.ReceiveWait, l.MaxReceiveWait)
	}
	if l.MaxVisibility > 0 && o.RedeliveryMax > l.MaxVisibility {
		return fmt.Errorf("redelivery max %v is longer than the queue's maximum visibility %v", o.RedeliveryMax, l.MaxVisibility)
	}
	if l.MaxReceives < 0 {
		return fmt.Errorf("the queue's maximum receives %d is negative", l.MaxReceives)
	}
	if l.MaxReceives > 0 && l.MaxReceivesUnknown != "" {
		return fmt.Errorf("the queue reports maximum receives %d and that it is unknown", l.MaxReceives)
	}
	if o.Semconv && l.System == "" {
		return errors.New("the queue reports no messaging system, which Options.Semconv needs")
	}
	return nil
}

// CheckOptions checks o against the limits of a queue.
func CheckOptions(o Options, l QueueLimits) error { return l.allows(o) }

// CheckSpecLimits checks the lease and the backoff of s against the limits of its queue.
func CheckSpecLimits[M Message](s Spec[M], l QueueLimits) error {
	if l.MaxVisibility > 0 && s.Lease > l.MaxVisibility {
		return fmt.Errorf("lease %v is longer than the queue's maximum visibility %v", s.Lease, l.MaxVisibility)
	}
	if l.MaxDelay > 0 {
		for _, b := range s.Backoff {
			if b > l.MaxDelay {
				return fmt.Errorf("backoff %v is longer than the queue's maximum delay %v", b, l.MaxDelay)
			}
		}
	}
	return nil
}

// Queue is a queue the loop reads. Receive returns at most one message: each worker handles one at
// a time, and nothing extends the visibility of a message waiting behind another. Several workers
// call one Queue concurrently.
type Queue interface {
	// Send puts a body on the queue after delay.
	Send(ctx context.Context, body []byte, delay time.Duration) error
	// Receive waits up to wait for one message; false means none came.
	Receive(ctx context.Context, wait time.Duration) (Received, bool, error)
	// Delete deletes a received message.
	Delete(ctx context.Context, r Received) error
	// ChangeVisibility hides a received message for d from now.
	ChangeVisibility(ctx context.Context, r Received, d time.Duration) error
	// Requeue sends the body again after delay and then deletes r, so a crash in between duplicates
	// the message instead of losing it.
	Requeue(ctx context.Context, r Received, delay time.Duration) error
	// Limits are the bounds Run checks every job kind against.
	Limits() QueueLimits
}

// Store keeps job items. Writes are conditional on the claim and the status; a failed condition
// returns ErrConflict, and a missing item ErrNotFound. Several workers call one Store concurrently.
// The loop relies on Get returning the last write, and on a write reported as done staying done.
type Store[M Message] interface {
	// Get returns ErrNotFound for a missing item.
	Get(ctx context.Context, partition, jobID string) (Item[M], error)
	// Checkpoint writes progress, extends the lease and returns the status.
	Checkpoint(ctx context.Context, c Claim, p Progress, lease time.Duration, now time.Time) (Status, error)
	// Finalize moves a running item to finalizing and extends the lease.
	Finalize(ctx context.Context, c Claim, lease time.Duration, now time.Time) error
	// Finish ends the job as succeeded. A handler reports a failure by returning an error, not by writing failed.
	Finish(ctx context.Context, c Claim, result string, now time.Time) error
	// MarkCanceled ends a canceling item as canceled. It sets FinishedAt to now and keeps LeaseUntil.
	MarkCanceled(ctx context.Context, c Claim, now time.Time) error
	// Take creates a running item with attempt 1. It returns ErrExists when the item is there. A store
	// whose client sends a write again must recognize its own Take and Retake.
	Take(ctx context.Context, service string, m M, lease time.Duration, now time.Time) (Item[M], error)
	// Retake takes over an item whose lease ran out, on condition that its attempt and failures are
	// still those of seen. A finalizing item goes back to running. A counted failure that reaches
	// maxErrors fails the job with the reason "gobworker: lease ran out before the attempt ended".
	Retake(ctx context.Context, seen Item[M], countFailure bool, maxErrors int, lease time.Duration, now time.Time) (Item[M], error)
	// CancelExpired ends a canceling item whose lease ran out. It sets FinishedAt to now and keeps
	// LeaseUntil, which is how the loop tells it from MarkCanceled.
	CancelExpired(ctx context.Context, c Claim, now time.Time) error
	// Release ends the lease of an attempt stopped on the stop signal, also a finalizing one, without
	// counting a failure.
	Release(ctx context.Context, c Claim, now time.Time) error
	// Fail counts a failure and fails the job at maxErrors, or at once when permanent. A canceling
	// job only counts it. One attempt fails once: a second Fail returns the item as the first left it.
	Fail(ctx context.Context, c Claim, reason string, permanent bool, maxErrors int, now time.Time) (Item[M], error)
}

// Protector keeps the process from being stopped by scale-in while a job runs.
type Protector interface {
	// Protect keeps the process from scale-in for d.
	Protect(ctx context.Context, d time.Duration) error
	// Unprotect ends the protection.
	Unprotect(ctx context.Context) error
	// Limits are the shortest and longest protection; zero means no bound. Run checks every job
	// kind's Protect against them.
	Limits() (minimum, maximum time.Duration)
}
