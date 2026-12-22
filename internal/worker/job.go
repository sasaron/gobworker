// Package worker implements gobworker: it runs jobs and event handlers from a message queue. A job
// keeps its state in a job item, so a job survives redelivery, worker restarts and deploys, and runs
// to a terminal status at most once per attempt number.
package worker

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Library defaults. Options fields left zero take these values.
const (
	DefaultLease          = 5 * time.Minute
	DefaultRetention      = 90 * 24 * time.Hour
	DefaultMaxErrors      = 5
	DefaultTimeout        = 6 * time.Hour
	DefaultHeartbeat      = time.Minute
	DefaultRedeliveryBase = 30 * time.Second
	DefaultRedeliveryMax  = 15 * time.Minute
	DefaultReceiveWait    = 20 * time.Second
	DefaultReceiveRetry   = 5 * time.Second
	DefaultCallTimeout    = 10 * time.Second
	DefaultRetryWindow    = 24 * time.Hour
	DefaultTimeLayout     = time.RFC3339
	DefaultPrefix         = "gobworker"
	DefaultTriggerPrefix  = "schedule:"
)

// DefaultBackoff is the wait after the n-th failure. After more failures than entries, the last entry applies.
var DefaultBackoff = []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute}

// Message is the constraint on the user's job message type. JobRef must work on the zero value
// and must not depend on anything but the message itself.
type Message interface {
	JobRef() Ref
}

// Ref identifies a job. Partition and ID together are the item key. Partition groups the jobs of one
// tenant or scope; it may be any string, including one with '#'.
type Ref struct {
	// Partition is the first part of the item key.
	Partition string
	// ID is the job ID, the second part of the item key.
	ID string
	// Kind picks the job's Spec.
	Kind string
}

// checkRef is the loop's rule for a decoded job: the ID is a key part and the kind picks the handler.
func checkRef(r Ref) error {
	switch {
	case r.ID == "" || strings.Contains(r.ID, "#"):
		return fmt.Errorf("%w: job ID %q is empty or has '#'", ErrInvalid, r.ID)
	case r.Kind == "":
		return fmt.Errorf("%w: job %s has no kind", ErrInvalid, r.ID)
	}
	return nil
}

// ValidateKey is the stores' rule for an item key: a partition, and a job ID without '#', which
// separates the two in a joined key.
func ValidateKey(partition, jobID string) error {
	if partition == "" || jobID == "" || strings.Contains(jobID, "#") {
		return fmt.Errorf("%w: partition %q, job ID %q", ErrInvalid, partition, jobID)
	}
	return nil
}

// Status is the state of a job item.
type Status string

const (
	// StatusRunning is a job held by a take.
	StatusRunning Status = "running"
	// StatusCanceling is a running job asked to cancel.
	StatusCanceling Status = "canceling"
	// StatusFinalizing is a job writing its last results; a cancel no longer applies.
	StatusFinalizing Status = "finalizing"
	// StatusSucceeded is a job that finished.
	StatusSucceeded Status = "succeeded"
	// StatusFailed is a job that failed permanently or reached its failure limit.
	StatusFailed Status = "failed"
	// StatusCanceled is a job that was canceled.
	StatusCanceled Status = "canceled"
)

// Terminal reports whether the job has ended: succeeded, failed or canceled.
func (s Status) Terminal() bool {
	switch s {
	case StatusSucceeded, StatusFailed, StatusCanceled:
		return true
	case StatusRunning, StatusCanceling, StatusFinalizing:
		return false
	}
	return false
}

// Item is a job item. Zero fields are unset. Attempt counts takes from 1, so a ReleasedAttempt or
// FailureAttempt of 0 matches no take. An item canceled before it was taken has no kind or payload.
type Item[M Message] struct {
	// Message is the job request.
	Message M
	// Service is the service that took the job.
	Service string
	// Status is the job's state.
	Status Status
	// CreatedAt is when the job was first taken or canceled.
	CreatedAt time.Time
	// FinishedAt is when the job ended.
	FinishedAt time.Time
	// LeaseUntil is when the current take's lease runs out.
	LeaseUntil time.Time
	// Attempt numbers the takes from 1.
	Attempt int
	// Failures counts failed attempts.
	Failures int
	// ReleasedAttempt is the last attempt released on the stop signal.
	ReleasedAttempt int
	// FailureAttempt is the attempt of the last failure.
	FailureAttempt int
	// FailureReason is the error text of the last failure, or "gobworker: lease ran out before the attempt ended" when a takeover failed the job.
	FailureReason string
	// Result is what Finish wrote.
	Result string
	// Progress is what the last checkpoint wrote.
	Progress Progress
}

// Claim is one take of an item. A write whose Attempt differs from the item's fails with ErrConflict,
// which stops an old handler from writing after another worker took the job over.
type Claim struct {
	// Partition is the item key's partition.
	Partition string
	// JobID is the item key's job ID.
	JobID string
	// Attempt is the take's attempt number.
	Attempt int
}

// claim is the claim of the item's current attempt.
func (it Item[M]) claim() Claim {
	ref := it.Message.JobRef()
	return Claim{Partition: ref.Partition, JobID: ref.ID, Attempt: it.Attempt}
}

// Progress holds counts from the start of the job, not increments; increments double count on redelivery.
type Progress struct {
	// Total is the number of units of work.
	Total int
	// Succeeded is the number of units done.
	Succeeded int
	// Failed is the number of units given up.
	Failed int
}

// Permanent wraps a failure that a retry can't fix. The loop fails the job on this attempt.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err wraps a Permanent error.
func IsPermanent(err error) bool {
	_, ok := errors.AsType[*permanentError](err)
	return ok
}

type permanentError struct{ err error }

func (p *permanentError) Error() string { return p.err.Error() }
func (p *permanentError) Unwrap() error { return p.err }

var (
	// ErrExists is returned by Take for an item that is already there.
	ErrExists = errors.New("gobworker: job item already exists")
	// ErrNotFound is returned for a missing item.
	ErrNotFound = errors.New("gobworker: job item not found")
	// ErrConflict is returned by a write whose claim or status condition failed.
	ErrConflict = errors.New("gobworker: job item status does not allow the transition")
	// ErrInvalid marks a message that can be read but is wrong. The loop deletes it.
	ErrInvalid = errors.New("gobworker: invalid message")
	// ErrUnreadable marks a message that can't be read. The loop keeps it for redelivery and the dead-letter queue.
	ErrUnreadable = errors.New("gobworker: unreadable message")
	// ErrReleased is returned by a handler that stopped on the stop signal. It is not counted as a failure.
	ErrReleased = errors.New("gobworker: released on stop signal")
	// ErrFinished is returned by Trigger for a scheduled run that already reached a terminal status.
	ErrFinished = errors.New("gobworker: scheduled run already finished")
)

// LeaseExpiredReason is the failure reason the stores write when a takeover fails the job.
const LeaseExpiredReason = "gobworker: lease ran out before the attempt ended"

// expiredCancel reports whether another worker's CancelExpired ended the item. It keeps the attempt,
// but unlike the handler's own cancellation it needs a lease that ran out.
func (it Item[M]) expiredCancel() bool {
	return it.Status == StatusCanceled && it.FinishedAt.After(it.LeaseUntil)
}

// ClaimOf is the claim of the item's current attempt, for the stores.
func ClaimOf[M Message](it Item[M]) Claim { return it.claim() }
