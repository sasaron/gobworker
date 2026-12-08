// Package gobworker runs jobs and event handlers from a message queue. A job keeps its state in a
// job item, so a job survives redelivery, worker restarts and deploys, and runs to a terminal status
// at most once per attempt number.
//
// The types here are aliases of the types in internal/worker, which document their fields and methods.
package gobworker

import (
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

// Message is the constraint on the user's job message type.
type Message = worker.Message

// Ref identifies a job. Partition and ID together are the item key.
type Ref = worker.Ref

// Status is the state of a job item.
type Status = worker.Status

// Job item statuses, written to the item as they are.
const (
	StatusRunning    = worker.StatusRunning
	StatusCanceling  = worker.StatusCanceling
	StatusFinalizing = worker.StatusFinalizing
	StatusSucceeded  = worker.StatusSucceeded
	StatusFailed     = worker.StatusFailed
	StatusCanceled   = worker.StatusCanceled
)

// Item is a job item.
type Item[M Message] = worker.Item[M]

// Claim is one take of an item.
type Claim = worker.Claim

// Progress holds counts from the start of the job, not increments.
type Progress = worker.Progress

// Permanent wraps a failure that a retry can't fix. The loop fails the job on this attempt.
func Permanent(err error) error { return worker.Permanent(err) }

// IsPermanent reports whether err wraps a Permanent error.
func IsPermanent(err error) bool { return worker.IsPermanent(err) }

var (
	// ErrNotFound is returned for a missing item.
	ErrNotFound = worker.ErrNotFound
	// ErrInvalid marks a message that can be read but is wrong. The loop deletes it.
	ErrInvalid = worker.ErrInvalid
	// ErrUnreadable marks a message that can't be read. The loop keeps it for redelivery.
	ErrUnreadable = worker.ErrUnreadable
	// ErrReleased is returned by a handler that stopped on the stop signal. It is not counted as a failure.
	ErrReleased = worker.ErrReleased
	// ErrExists is returned by Store.Take for an item that already exists.
	ErrExists = worker.ErrExists
	// ErrConflict is returned by a Store write whose condition on the item does not hold.
	ErrConflict = worker.ErrConflict
)

// Codec translates between queue bodies and the user's messages.
type Codec[M Message] = worker.Codec[M]

// RunCodec builds the jobs the library starts itself: scheduled runs and reruns.
type RunCodec[M Message] = worker.RunCodec[M]

// ItemCodec turns messages into stored fields and back.
type ItemCodec[M Message] = worker.ItemCodec[M]

// EnvelopeKind tells what a decoded body carries.
type EnvelopeKind = worker.EnvelopeKind

// Envelope kinds.
const (
	JobEnvelope   = worker.JobEnvelope
	EventEnvelope = worker.EventEnvelope
	DropEnvelope  = worker.DropEnvelope
)

// Envelope is a decoded queue body.
type Envelope[M Message] = worker.Envelope[M]

// Identified is an event value that names its source and its ID, which together identify the event.
type Identified = worker.Identified

// EventKey returns a subscriber's idempotency key for the event value it was given. ok is false,
// without an error, for a value that is not Identified. The library stores nothing.
func EventKey(value any, subscriber string) (key string, ok bool, err error) {
	return worker.EventKey(value, subscriber)
}

// Received is one received message.
type Received = worker.Received

// QueueLimits are a queue driver's bounds.
type QueueLimits = worker.QueueLimits

// Queue is a queue the loop reads.
type Queue = worker.Queue

// Store keeps job items.
type Store[M Message] = worker.Store[M]

// Protector keeps the process from being stopped by scale-in while a job runs.
type Protector = worker.Protector

// Options are the library settings shared by Deps and dynamostore.New.
type Options = worker.Options

// Period names a scheduled task and says how often it runs.
type Period = worker.Period

// Spec describes a job kind.
type Spec[M Message] = worker.Spec[M]

// Task is one take of a job, handed to its handler.
type Task[M Message] = worker.Task[M]

// NewTask builds the task of one take; the loop does this, and tests of handlers do too.
func NewTask[M Message](it Item[M], s Store[M], stop <-chan struct{}, lease time.Duration, now func() time.Time) *Task[M] {
	return worker.NewTask(it, s, stop, lease, now)
}

// Registry holds the job kinds, subscriptions and scheduled tasks of one service.
type Registry[M Message] = worker.Registry[M]

// NewRegistry takes the periods of the service's scheduled tasks.
func NewRegistry[M Message](periods ...Period) *Registry[M] { return worker.NewRegistry[M](periods...) }

// Unit is one job a long scheduled task sends per run.
type Unit[M Message] = worker.Unit[M]

// QueueConfig is one queue a loop reads.
type QueueConfig[M Message] = worker.QueueConfig[M]

// Part is the part of a registry that one queue handles.
type Part[M Message] = worker.Part[M]

// Deps are what a Loop runs on.
type Deps[M Message] = worker.Deps[M]

// Loop receives messages from the queues Deps.Queues names and handles them. Its Trigger and Rerun
// methods send the jobs that run a scheduled task once and rerun a failed job.
type Loop[M Message] = worker.Loop[M]

// New checks d without I/O. Run and Once open the queues and check the job kinds against their limits.
func New[M Message](d Deps[M]) (*Loop[M], error) { return worker.New(d) }
