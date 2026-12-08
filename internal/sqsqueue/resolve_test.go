package sqsqueue_test

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	"github.com/sasaron/gobworker/internal/sqsqueue"
)

// missing is a client for which no queue exists.
type missing struct{ sqsqueue.Client }

func (missing) GetQueueUrl(context.Context, *sqs.GetQueueUrlInput, ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error) {
	return nil, &types.QueueDoesNotExist{Message: new("The specified queue does not exist.")}
}

// Resolve fails on a missing queue, so worker.New refuses to start.
func TestResolve_MissingQueue_Fails(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), missing{}, "imports")
	var notExist *types.QueueDoesNotExist
	if q != nil || !errors.As(err, &notExist) {
		t.Errorf("Resolve() = %v, %v, want no queue and a QueueDoesNotExist", q, err)
	}
	want := "sqsqueue: can't resolve queue imports: QueueDoesNotExist: The specified queue does not exist."
	if err == nil || err.Error() != want {
		t.Errorf("Resolve() error = %v, want %s", err, want)
	}
}

const queueURL = "https://sqs.us-east-1.amazonaws.com/123456789012/imports"

type existing struct {
	sqsqueue.Client
	attributes map[string]string
	fails      error
	asked      *sqs.GetQueueAttributesInput
}

func (*existing) GetQueueUrl(context.Context, *sqs.GetQueueUrlInput, ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error) {
	return &sqs.GetQueueUrlOutput{QueueUrl: new(queueURL)}, nil
}

func (e *existing) GetQueueAttributes(_ context.Context, in *sqs.GetQueueAttributesInput, _ ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	e.asked = in
	if e.fails != nil {
		return nil, e.fails
	}
	return &sqs.GetQueueAttributesOutput{Attributes: e.attributes}, nil
}

func withPolicy(policy string) *existing {
	return &existing{attributes: map[string]string{"RedrivePolicy": policy}}
}

func TestResolve_RedrivePolicy_ReportsItsMaxReceiveCount(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), withPolicy(`{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:123456789012:imports-dlq","maxReceiveCount":20}`), "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got := q.Limits().MaxReceives; got != 20 {
		t.Errorf("Limits().MaxReceives = %d, want 20", got)
	}
}

// The AWS SDK examples write the count as a quoted number.
func TestResolve_RedrivePolicyWithQuotedCount_ReportsItsMaxReceiveCount(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), withPolicy(`{"maxReceiveCount":"5","deadLetterTargetArn":"arn:aws:sqs:us-east-1:123456789012:imports-dlq"}`), "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got := q.Limits().MaxReceives; got != 5 {
		t.Errorf("Limits().MaxReceives = %d, want 5", got)
	}
}

func TestResolve_NoRedrivePolicy_ReportsNoReceiveLimit(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), &existing{}, "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got := q.Limits().MaxReceives; got != 0 {
		t.Errorf("Limits().MaxReceives = %d, want 0", got)
	}
}

func TestResolve_RedrivePolicyWithoutCount_ReportsNoReceiveLimit(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), withPolicy(`{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:123456789012:imports-dlq"}`), "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got := q.Limits().MaxReceives; got != 0 {
		t.Errorf("Limits().MaxReceives = %d, want 0", got)
	}
}

func TestResolve_ResolvedQueue_AsksForItsRedrivePolicyOnly(t *testing.T) {
	c := &existing{}
	if _, err := sqsqueue.Resolve(t.Context(), c, "imports"); err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if c.asked == nil || *c.asked.QueueUrl != queueURL || len(c.asked.AttributeNames) != 1 || c.asked.AttributeNames[0] != "RedrivePolicy" {
		t.Errorf("GetQueueAttributes input = %+v, want RedrivePolicy of %s", c.asked, queueURL)
	}
}

func deniedWith(code string) *existing {
	return &existing{fails: &smithy.OperationError{ServiceID: "SQS", OperationName: "GetQueueAttributes", Err: &smithy.GenericAPIError{Code: code, Message: "not authorized"}}}
}

func TestResolve_RedrivePolicyAccessDenied_ReportsTheReceiveLimitUnknown(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), deniedWith("AccessDenied"), "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	want := "sqs:GetQueueAttributes is denied, so the redrive policy can't be read: operation error SQS: GetQueueAttributes, api error AccessDenied: not authorized"
	if got := q.Limits().MaxReceivesUnknown; got != want {
		t.Errorf("Limits().MaxReceivesUnknown = %s, want %s", got, want)
	}
}

func TestResolve_RedrivePolicyAccessDeniedException_ReportsTheReceiveLimitUnknown(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), deniedWith("AccessDeniedException"), "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	want := "sqs:GetQueueAttributes is denied, so the redrive policy can't be read: operation error SQS: GetQueueAttributes, api error AccessDeniedException: not authorized"
	if got := q.Limits().MaxReceivesUnknown; got != want {
		t.Errorf("Limits().MaxReceivesUnknown = %s, want %s", got, want)
	}
}

func TestResolve_RedrivePolicyAccessDenied_ReportsNoReceiveLimit(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), deniedWith("AccessDenied"), "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got := q.Limits().MaxReceives; got != 0 {
		t.Errorf("Limits().MaxReceives = %d, want 0", got)
	}
}

func TestResolve_RedrivePolicyAccessDenied_UsesTheResolvedURL(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), deniedWith("AccessDenied"), "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got := q.URL(); got != queueURL {
		t.Errorf("URL() = %s, want %s", got, queueURL)
	}
}

func TestResolve_RedrivePolicyThrottled_FailsNamingTheAction(t *testing.T) {
	c := &existing{fails: &smithy.GenericAPIError{Code: "RequestThrottled", Message: "slow down"}}
	q, err := sqsqueue.Resolve(t.Context(), c, "imports")
	want := "sqsqueue: can't read the redrive policy of queue imports with GetQueueAttributes: api error RequestThrottled: slow down"
	if q != nil || err == nil || err.Error() != want {
		t.Errorf("Resolve() = %v, %v, want no queue and %s", q, err, want)
	}
}

func TestResolve_RedrivePolicyErrorWithoutACode_FailsNamingTheAction(t *testing.T) {
	c := &existing{fails: errors.New("AccessDenied: not authorized")}
	q, err := sqsqueue.Resolve(t.Context(), c, "imports")
	want := "sqsqueue: can't read the redrive policy of queue imports with GetQueueAttributes: AccessDenied: not authorized"
	if q != nil || err == nil || err.Error() != want {
		t.Errorf("Resolve() = %v, %v, want no queue and %s", q, err, want)
	}
}

func TestResolve_RedrivePolicyRead_ReportsTheReceiveLimitKnown(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), &existing{}, "imports")
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if got := q.Limits().MaxReceivesUnknown; got != "" {
		t.Errorf("Limits().MaxReceivesUnknown = %s, want it empty", got)
	}
}

func TestResolve_RedrivePolicyWithZeroCount_Fails(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), withPolicy(`{"maxReceiveCount":0}`), "imports")
	want := "sqsqueue: queue imports: redrive policy has maxReceiveCount 0, want a positive whole number"
	if q != nil || err == nil || err.Error() != want {
		t.Errorf("Resolve() = %v, %v, want no queue and %s", q, err, want)
	}
}

func TestResolve_UnreadableRedrivePolicy_Fails(t *testing.T) {
	q, err := sqsqueue.Resolve(t.Context(), withPolicy(`{"maxReceiveCount":`), "imports")
	want := "sqsqueue: queue imports: can't read the redrive policy: unexpected end of JSON input"
	if q != nil || err == nil || err.Error() != want {
		t.Errorf("Resolve() = %v, %v, want no queue and %s", q, err, want)
	}
}

func TestNew_ReadsNothing_ReportsNoReceiveLimit(t *testing.T) {
	if got := sqsqueue.New(nil, queueURL).Limits().MaxReceives; got != 0 {
		t.Errorf("Limits().MaxReceives = %d, want 0", got)
	}
}
