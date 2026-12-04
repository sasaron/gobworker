// Package sqsqueue sends and receives on one Amazon SQS standard queue. It doesn't read bodies.
//
// The driver calls SendMessage, ReceiveMessage, DeleteMessage and ChangeMessageVisibility, and
// GetQueueUrl in Resolve.
package sqsqueue

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/sasaron/gobworker"
)

// SQS limits on DelaySeconds, VisibilityTimeout and WaitTimeSeconds.
const (
	MaxDelay       = 15 * time.Minute
	MaxVisibility  = 12 * time.Hour
	MaxReceiveWait = 20 * time.Second
)

// API is the part of *sqs.Client the queue calls.
type API interface {
	SendMessage(context.Context, *sqs.SendMessageInput, ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
	ReceiveMessage(context.Context, *sqs.ReceiveMessageInput, ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(context.Context, *sqs.DeleteMessageInput, ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	ChangeMessageVisibility(context.Context, *sqs.ChangeMessageVisibilityInput, ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error)
}

// Client also resolves queue names.
type Client interface {
	API
	GetQueueUrl(context.Context, *sqs.GetQueueUrlInput, ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error)
}

// Queue is a gobworker.Queue on one SQS standard queue. It is safe for concurrent use.
type Queue struct {
	api API
	url string
}

// New uses the queue at url.
func New(api API, url string) *Queue {
	return &Queue{api: api, url: url}
}

// Resolve looks up the URL of the queue named name.
func Resolve(ctx context.Context, api Client, name string) (*Queue, error) {
	out, err := api.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &name})
	if err != nil {
		return nil, fmt.Errorf("sqsqueue: can't resolve queue %s: %w", name, err)
	}
	return New(api, aws.ToString(out.QueueUrl)), nil
}

// URL is the queue URL.
func (q *Queue) URL() string { return q.url }

// Limits are the SQS maximum delay, visibility and receive wait.
func (q *Queue) Limits() gobworker.QueueLimits {
	return gobworker.QueueLimits{MaxDelay: MaxDelay, MaxVisibility: MaxVisibility, MaxReceiveWait: MaxReceiveWait}
}

// Send rejects a delay over MaxDelay before calling SQS.
func (q *Queue) Send(ctx context.Context, body []byte, delay time.Duration) error {
	if delay > MaxDelay {
		return fmt.Errorf("sqsqueue: delay %v is longer than %v", delay, MaxDelay)
	}
	s := string(body)
	if _, err := q.api.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:     &q.url,
		MessageBody:  &s,
		DelaySeconds: seconds(delay),
	}); err != nil {
		return fmt.Errorf("sqsqueue: can't send the message: %w", err)
	}
	return nil
}

// Receive takes one message at a time: with a batch, later messages would wait for earlier ones
// while their visibility runs out and another worker gets them too. It rejects a wait over
// MaxReceiveWait before calling SQS.
func (q *Queue) Receive(ctx context.Context, wait time.Duration) (gobworker.Received, bool, error) {
	if wait > MaxReceiveWait {
		return gobworker.Received{}, false, fmt.Errorf("sqsqueue: receive wait %v is longer than %v", wait, MaxReceiveWait)
	}
	out, err := q.api.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:                    &q.url,
		MaxNumberOfMessages:         1,
		WaitTimeSeconds:             seconds(wait),
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameApproximateReceiveCount},
	})
	if err != nil {
		return gobworker.Received{}, false, fmt.Errorf("sqsqueue: can't receive: %w", err)
	}
	if len(out.Messages) == 0 {
		return gobworker.Received{}, false, nil
	}
	m := out.Messages[0]
	n, err := strconv.Atoi(m.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)])
	if err != nil {
		return gobworker.Received{}, false, fmt.Errorf("sqsqueue: can't read ApproximateReceiveCount: %w", err)
	}
	return gobworker.Received{
		ID:           aws.ToString(m.MessageId),
		Body:         []byte(aws.ToString(m.Body)),
		Handle:       aws.ToString(m.ReceiptHandle),
		ReceiveCount: n,
	}, true, nil
}

// Delete deletes a received message.
func (q *Queue) Delete(ctx context.Context, r gobworker.Received) error {
	if _, err := q.api.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      &q.url,
		ReceiptHandle: &r.Handle,
	}); err != nil {
		return fmt.Errorf("sqsqueue: can't delete the message: %w", err)
	}
	return nil
}

// ChangeVisibility rejects a visibility over MaxVisibility before calling SQS.
func (q *Queue) ChangeVisibility(ctx context.Context, r gobworker.Received, d time.Duration) error {
	if d > MaxVisibility {
		return fmt.Errorf("sqsqueue: visibility %v is longer than %v", d, MaxVisibility)
	}
	if _, err := q.api.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          &q.url,
		ReceiptHandle:     &r.Handle,
		VisibilityTimeout: seconds(d),
	}); err != nil {
		return fmt.Errorf("sqsqueue: can't change visibility: %w", err)
	}
	return nil
}

// Requeue sends before deleting: deleting first would lose the message on a crash in between.
func (q *Queue) Requeue(ctx context.Context, r gobworker.Received, delay time.Duration) error {
	if err := q.Send(ctx, r.Body, delay); err != nil {
		return err
	}
	return q.Delete(ctx, r)
}

// seconds rounds up, so a message isn't visible before the rest of a lease; SQS rejects negatives.
func seconds(d time.Duration) int32 {
	if d <= 0 {
		return 0
	}
	return int32((d + time.Second - 1) / time.Second) //nolint:gosec // callers pass at most MaxVisibility
}
