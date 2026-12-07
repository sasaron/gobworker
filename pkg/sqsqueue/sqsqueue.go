// Package sqsqueue sends and receives on one Amazon SQS standard queue. It doesn't read bodies.
//
// The driver calls SendMessage, ReceiveMessage, DeleteMessage and ChangeMessageVisibility, and
// GetQueueUrl and GetQueueAttributes in Resolve. Queue is an alias of the type in
// internal/sqsqueue, which documents its methods.
package sqsqueue

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/sasaron/gobworker/internal/sqsqueue"
)

// Queue is a gobworker.Queue on one SQS standard queue. Its Limits are the SQS maximums and, from
// Resolve, the maxReceiveCount of the queue's redrive policy.
type Queue = sqsqueue.Queue

// New uses the queue at url. It reads nothing, so the queue reports no receive limit.
func New(c *sqs.Client, url string) *Queue { return sqsqueue.New(c, url) }

// Resolve looks up the URL of the queue named name and reads the receive limit from its redrive policy.
func Resolve(ctx context.Context, c *sqs.Client, name string) (*Queue, error) {
	return sqsqueue.Resolve(ctx, c, name)
}
