// Package memqueue is a queue in memory with delays, visibility timeouts and receive counts. It is
// for tests and local runs. Its default limits match Amazon SQS. The types here are aliases of the
// types in internal/memqueue, which document their fields and methods.
package memqueue

import "github.com/sasaron/gobworker/internal/memqueue"

// Message is a snapshot of one message.
type Message = memqueue.Message

// Options configure a Queue. Zero fields take the defaults.
type Options = memqueue.Options

// Queue is a gobworker.Queue in memory.
type Queue = memqueue.Queue

// New returns an empty queue.
func New(o Options) *Queue { return memqueue.New(o) }
