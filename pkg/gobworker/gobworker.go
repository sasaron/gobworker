// Package gobworker runs jobs and event handlers from a message queue. A job keeps its state in a
// job item, so a job survives redelivery, worker restarts and deploys, and runs to a terminal status
// at most once per attempt number.
//
// The types here are aliases of the types in internal/worker, which document their fields and methods.
package gobworker

import (
	"context"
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
)

// Codec translates between queue bodies and the user's messages.
type Codec[M Message] = worker.Codec[M]

// RunCodec builds the jobs the library starts itself: scheduled runs and reruns.
type RunCodec[M Message] = worker.RunCodec[M]

// Fields are what a store keeps of a message besides its Ref.
type Fields = worker.Fields

// ItemCodec turns messages into stored fields and back.
type ItemCodec[M Message] = worker.ItemCodec[M]

// IDs derives job IDs.
type IDs = worker.IDs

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

// Received is one received message.
type Received = worker.Received

// QueueLimits are a queue driver's bounds.
type QueueLimits = worker.QueueLimits

// Sender puts a body on a queue after delay.
type Sender = worker.Sender

// Queue is a queue the loop reads.
type Queue = worker.Queue

// Getter reads one item.
type Getter[M Message] = worker.Getter[M]

// Store keeps job items.
type Store[M Message] = worker.Store[M]

// Recorder is what a handler writes to its item.
type Recorder = worker.Recorder

// ProtectLimits are a protector driver's bounds on one protection.
type ProtectLimits = worker.ProtectLimits

// Protector keeps the process from being stopped by scale-in while a job runs.
type Protector = worker.Protector

// Clock returns the current time.
type Clock = worker.Clock

// Options are the library settings shared by Deps, TriggerEnv and dynamostore.New.
type Options = worker.Options

// Period names a scheduled task and says how often it runs.
type Period = worker.Period

// Handler runs a job.
type Handler[M Message] = worker.Handler[M]

// Spec describes a job kind.
type Spec[M Message] = worker.Spec[M]

// Task is one take of a job, handed to its handler.
type Task[M Message] = worker.Task[M]

// NewTask builds the task of one take; the loop does this, and tests of handlers do too.
func NewTask[M Message](it Item[M], lease time.Duration, r Recorder, stop <-chan struct{}, c Clock) *Task[M] {
	return worker.NewTask(it, lease, r, stop, c)
}

// Parallel runs fn for i from 0 to n-1, at most limit at a time, and stops starting new ones after an
// error or the stop signal.
func Parallel[M Message](ctx context.Context, t *Task[M], limit, n int, fn func(ctx context.Context, i int) error, done func(ctx context.Context, finished int) error) error {
	return worker.Parallel(ctx, t, limit, n, fn, done)
}

// Subscriber handles one event.
type Subscriber = worker.Subscriber

// Result is what a subscriber asks of the message it handled.
type Result = worker.Result

// Registry holds the job kinds, subscriptions and scheduled tasks of one service.
type Registry[M Message] = worker.Registry[M]

// NewRegistry takes the periods of the service's scheduled tasks.
func NewRegistry[M Message](periods ...Period) *Registry[M] { return worker.NewRegistry[M](periods...) }

// ScheduledFunc is a short scheduled task.
type ScheduledFunc = worker.ScheduledFunc

// Unit is one job a long scheduled task sends per run.
type Unit[M Message] = worker.Unit[M]

// ScheduledJobs is a long scheduled task: per run, it sends one job per unit.
type ScheduledJobs[M Message] = worker.ScheduledJobs[M]

// Config says which queues a loop reads and which registries handle them.
type Config[M Message] = worker.Config[M]

// QueueConfig is one queue a loop reads.
type QueueConfig[M Message] = worker.QueueConfig[M]

// Dispatcher starts jobs.
type Dispatcher[M Message] = worker.Dispatcher[M]

// Deps are what a Loop runs on.
type Deps[M Message] = worker.Deps[M]

// Loop receives messages from the queues its Config names and handles them.
type Loop[M Message] = worker.Loop[M]

// New opens every configured queue and checks the job kinds of each against its limits.
func New[M Message](ctx context.Context, d Deps[M]) (*Loop[M], error) { return worker.New(ctx, d) }

// TriggerEnv is what Trigger needs.
type TriggerEnv[M Message] = worker.TriggerEnv[M]

// Trigger reads "schedule <name> [<scheduled time> [--attempt <n>]]" and sends the job that runs the
// scheduled task once.
func Trigger[M Message](ctx context.Context, args []string, e TriggerEnv[M]) error {
	return worker.Trigger(ctx, args, e)
}

// RerunEnv is what Rerun needs.
type RerunEnv[M Message] = worker.RerunEnv[M]

// Rerun sends a failed job again as a new job whose ID derives from the failed one.
func Rerun[M Message](ctx context.Context, e RerunEnv[M], partition, jobID string) error {
	return worker.Rerun(ctx, e, partition, jobID)
}
