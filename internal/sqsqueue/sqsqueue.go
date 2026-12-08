// Package sqsqueue sends and receives on one Amazon SQS standard queue. It doesn't read bodies.
//
// The driver calls SendMessage, ReceiveMessage, DeleteMessage and ChangeMessageVisibility, and
// GetQueueUrl and GetQueueAttributes in Resolve. Resolve works without GetQueueAttributes.
package sqsqueue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	"github.com/sasaron/gobworker/internal/worker"
)

// SQS limits on DelaySeconds, VisibilityTimeout and WaitTimeSeconds.
const (
	MaxDelay       = 15 * time.Minute
	MaxVisibility  = 12 * time.Hour
	MaxReceiveWait = 20 * time.Second
)

// System is the name the OpenTelemetry messaging conventions give SQS.
const System = "aws.sqs"

// API is the part of *sqs.Client the queue calls.
type API interface {
	SendMessage(context.Context, *sqs.SendMessageInput, ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
	ReceiveMessage(context.Context, *sqs.ReceiveMessageInput, ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(context.Context, *sqs.DeleteMessageInput, ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	ChangeMessageVisibility(context.Context, *sqs.ChangeMessageVisibilityInput, ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error)
}

// Client also resolves queue names and reads the redrive policy.
type Client interface {
	API
	GetQueueUrl(context.Context, *sqs.GetQueueUrlInput, ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error)
	GetQueueAttributes(context.Context, *sqs.GetQueueAttributesInput, ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error)
}

// Queue is a worker.Queue on one SQS standard queue. It is safe for concurrent use.
type Queue struct {
	api         API
	url         string
	maxReceives int
	unknown     string
}

// New uses the queue at url and reports no receive limit.
func New(api API, url string) *Queue {
	return &Queue{api: api, url: url}
}

// Resolve looks up the URL of the queue named name and reads its redrive policy when it is allowed to.
func Resolve(ctx context.Context, api Client, name string) (*Queue, error) {
	out, err := api.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &name})
	if err != nil {
		return nil, fmt.Errorf("sqsqueue: can't resolve queue %s: %w", name, err)
	}
	q := New(api, aws.ToString(out.QueueUrl))
	attrs, err := api.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       out.QueueUrl,
		AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameRedrivePolicy},
	})
	if denied(err) {
		q.unknown = fmt.Sprintf("sqs:GetQueueAttributes is denied, so the redrive policy can't be read: %v", err)
		return q, nil
	}
	if err != nil {
		return nil, fmt.Errorf("sqsqueue: can't read the redrive policy of queue %s with GetQueueAttributes: %w", name, err)
	}
	if q.maxReceives, err = maxReceives(attrs.Attributes[string(types.QueueAttributeNameRedrivePolicy)]); err != nil {
		return nil, fmt.Errorf("sqsqueue: queue %s: %w", name, err)
	}
	return q, nil
}

// Only a denial is passed over: it is the same at every start, and a throttle or a timeout is not.
func denied(err error) bool {
	e, ok := errors.AsType[smithy.APIError](err)
	return ok && (e.ErrorCode() == "AccessDenied" || e.ErrorCode() == "AccessDeniedException")
}

// Policies are written with the count as a number or as a quoted number; json.Number reads both.
func maxReceives(policy string) (int, error) {
	if policy == "" {
		return 0, nil
	}
	var p struct {
		MaxReceiveCount json.Number `json:"maxReceiveCount"`
	}
	if err := json.Unmarshal([]byte(policy), &p); err != nil {
		return 0, fmt.Errorf("can't read the redrive policy: %w", err)
	}
	if p.MaxReceiveCount == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(p.MaxReceiveCount.String())
	if err != nil || n < 1 {
		return 0, fmt.Errorf("redrive policy has maxReceiveCount %s, want a positive whole number", p.MaxReceiveCount)
	}
	return n, nil
}

// URL is the queue URL.
func (q *Queue) URL() string { return q.url }

// Limits are the SQS maximums and the redrive policy's maxReceiveCount.
func (q *Queue) Limits() worker.QueueLimits {
	return worker.QueueLimits{MaxDelay: MaxDelay, MaxVisibility: MaxVisibility, MaxReceiveWait: MaxReceiveWait, MaxReceives: q.maxReceives, MaxReceivesUnknown: q.unknown, System: System}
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
func (q *Queue) Receive(ctx context.Context, wait time.Duration) (worker.Received, bool, error) {
	if wait > MaxReceiveWait {
		return worker.Received{}, false, fmt.Errorf("sqsqueue: receive wait %v is longer than %v", wait, MaxReceiveWait)
	}
	out, err := q.api.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:                    &q.url,
		MaxNumberOfMessages:         1,
		WaitTimeSeconds:             seconds(wait),
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameApproximateReceiveCount},
	})
	if err != nil {
		return worker.Received{}, false, fmt.Errorf("sqsqueue: can't receive: %w", err)
	}
	if len(out.Messages) == 0 {
		return worker.Received{}, false, nil
	}
	m := out.Messages[0]
	n, err := strconv.Atoi(m.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)])
	if err != nil {
		return worker.Received{}, false, fmt.Errorf("sqsqueue: can't read ApproximateReceiveCount: %w", err)
	}
	return worker.Received{
		ID:           aws.ToString(m.MessageId),
		Body:         []byte(aws.ToString(m.Body)),
		Handle:       aws.ToString(m.ReceiptHandle),
		ReceiveCount: n,
	}, true, nil
}

// Delete deletes a received message.
func (q *Queue) Delete(ctx context.Context, r worker.Received) error {
	if _, err := q.api.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      &q.url,
		ReceiptHandle: &r.Handle,
	}); err != nil {
		return fmt.Errorf("sqsqueue: can't delete the message: %w", err)
	}
	return nil
}

// ChangeVisibility rejects a visibility over MaxVisibility before calling SQS.
func (q *Queue) ChangeVisibility(ctx context.Context, r worker.Received, d time.Duration) error {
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
func (q *Queue) Requeue(ctx context.Context, r worker.Received, delay time.Duration) error {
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
	return int32(min((d+time.Second-1)/time.Second, math.MaxInt32))
}
