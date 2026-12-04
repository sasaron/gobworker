// Package sqsqueue sends and receives on one Amazon SQS standard queue. It doesn't read bodies.
//
// The driver calls SendMessage, ReceiveMessage, DeleteMessage and ChangeMessageVisibility, and
// GetQueueUrl in Resolve. The types here are aliases of the types in internal/sqsqueue, which
// document their methods.
package sqsqueue

import (
	"context"

	"github.com/sasaron/gobworker/internal/sqsqueue"
)

// API is the part of *sqs.Client the queue calls.
type API = sqsqueue.API

// Client also resolves queue names.
type Client = sqsqueue.Client

// Queue is a gobworker.Queue on one SQS standard queue. Its Limits are the SQS maximums.
type Queue = sqsqueue.Queue

// New uses the queue at url.
func New(api API, url string) *Queue { return sqsqueue.New(api, url) }

// Resolve looks up the URL of the queue named name.
func Resolve(ctx context.Context, api Client, name string) (*Queue, error) {
	return sqsqueue.Resolve(ctx, api, name)
}
