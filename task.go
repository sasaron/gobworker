package gobworker

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Recorder is what a handler writes to its item.
type Recorder interface {
	// Checkpoint writes progress, extends the lease and returns the status.
	Checkpoint(ctx context.Context, c Claim, p Progress, lease time.Duration, now time.Time) (Status, error)
	// Finalize moves a running item to finalizing and extends the lease.
	Finalize(ctx context.Context, c Claim, lease time.Duration, now time.Time) error
	// Finish ends the job as succeeded. A handler reports a failure by returning an error, not by writing failed.
	Finish(ctx context.Context, c Claim, result string, now time.Time) error
	// MarkCanceled ends a canceling item as canceled.
	MarkCanceled(ctx context.Context, c Claim, now time.Time) error
}

// Handler runs a job. When it returns nil, the item must be terminal. When Stopping closes, it
// finishes the current step and returns ErrReleased. The loop's workers call handlers concurrently.
type Handler[M Message] func(ctx context.Context, t *Task[M]) error

// Spec describes a job kind. New fills zero Lease, MaxErrors, Backoff and Timeout from Deps.Options.
// Protect of 0 sets no task protection. Timeout bounds Protect from below and marks overdue jobs; it
// does not stop the handler. Rerunnable allows Rerun on failed jobs of this kind: set it only on kinds
// that decide from the business rows whether work is done, so a rerun skips what an earlier try wrote.
type Spec[M Message] struct {
	// Handler runs one take of the job.
	Handler Handler[M]
	// Protect is how long the Protector keeps the process from scale-in while the job runs.
	Protect time.Duration
	// Timeout is when a running job starts to be reported as overdue.
	Timeout time.Duration
	// Lease is how long a take holds the item without a checkpoint.
	Lease time.Duration
	// MaxErrors is the number of failures that fails the job.
	MaxErrors int
	// Backoff is the wait after the n-th failure; the last entry repeats.
	Backoff []time.Duration
	// Rerunnable allows Rerun on failed jobs of this kind.
	Rerunnable bool
}

func (s Spec[M]) backoffAfter(failures int) time.Duration {
	return s.Backoff[min(max(failures, 1), len(s.Backoff))-1]
}

func (s Spec[M]) withDefaults(o Options) Spec[M] {
	if s.Lease == 0 {
		s.Lease = o.Lease
	}
	if s.Timeout == 0 {
		s.Timeout = o.Timeout
	}
	if s.MaxErrors == 0 {
		s.MaxErrors = o.MaxErrors
	}
	if len(s.Backoff) == 0 {
		s.Backoff = o.Backoff
	}
	return s
}

// Validate compares Protect with Timeout only when Timeout is set; AddJob does not fill it. New
// compares Protect with the default timeout, and with the queue and protector limits.
func (s Spec[M]) Validate() error {
	if s.Handler == nil {
		return errors.New("gobworker: no handler")
	}
	switch {
	case s.Protect < 0:
		return fmt.Errorf("gobworker: protection %v is negative", s.Protect)
	case s.Timeout < 0:
		return fmt.Errorf("gobworker: timeout %v is negative", s.Timeout)
	case s.Protect > 0 && s.Timeout > 0 && s.Protect < s.Timeout:
		return fmt.Errorf("gobworker: protection %v is shorter than timeout %v", s.Protect, s.Timeout)
	}
	if s.Lease < 0 {
		return fmt.Errorf("gobworker: lease %v is negative", s.Lease)
	}
	if s.MaxErrors < 0 {
		return fmt.Errorf("gobworker: max errors %d is negative", s.MaxErrors)
	}
	for _, d := range s.Backoff {
		if d < 0 {
			return fmt.Errorf("gobworker: backoff %v is negative", d)
		}
	}
	return nil
}

// Task is one take of a job, handed to its handler. Claim is not re-read from the item: after a
// takeover, the old handler keeps its own attempt number and its writes fail.
type Task[M Message] struct {
	// Message is the job request.
	Message M
	// Claim is this take's claim.
	Claim Claim
	// LastAttempt reports whether a failure on this try fails the job. Handlers that report failures
	// back to the requester read it.
	LastAttempt bool

	lease    time.Duration
	recorder Recorder
	stop     <-chan struct{}
	clock    Clock
}

// NewTask builds the task of one take; the loop does this, and tests of handlers do too.
func NewTask[M Message](it Item[M], lease time.Duration, r Recorder, stop <-chan struct{}, c Clock) *Task[M] {
	return &Task[M]{Message: it.Message, Claim: it.Claim(), lease: lease, recorder: r, stop: stop, clock: c}
}

// Stopping closes on the stop signal.
func (t *Task[M]) Stopping() <-chan struct{} { return t.stop }

// Checkpoint writes progress, extends the lease and returns the item's status.
func (t *Task[M]) Checkpoint(ctx context.Context, p Progress) (Status, error) {
	return t.recorder.Checkpoint(ctx, t.Claim, p, t.lease, t.clock.Now())
}

// Finalize moves the item to finalizing; a cancel request no longer applies after it.
func (t *Task[M]) Finalize(ctx context.Context) error {
	return t.recorder.Finalize(ctx, t.Claim, t.lease, t.clock.Now())
}

// Finish ends a finalizing job as succeeded.
func (t *Task[M]) Finish(ctx context.Context, result string) error {
	return t.recorder.Finish(ctx, t.Claim, result, t.clock.Now())
}

// MarkCanceled ends a canceling job as canceled.
func (t *Task[M]) MarkCanceled(ctx context.Context) error {
	return t.recorder.MarkCanceled(ctx, t.Claim, t.clock.Now())
}

// Step checks the stop signal, runs one step with fn and writes the progress fn returns. The handler
// returns err as is when err is set or canceled is true.
func (t *Task[M]) Step(ctx context.Context, fn func(ctx context.Context) (Progress, error)) (canceled bool, err error) {
	select {
	case <-t.stop:
		return false, ErrReleased
	default:
	}
	p, err := fn(ctx)
	if err != nil {
		return false, err
	}
	st, err := t.Checkpoint(ctx, p)
	if err != nil || st != StatusCanceling {
		return false, err
	}
	return true, t.MarkCanceled(ctx)
}
