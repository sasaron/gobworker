package sqsqueue_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/sasaron/gobworker/internal/queuetest"
	"github.com/sasaron/gobworker/internal/sqsqueue"
	"github.com/sasaron/gobworker/internal/worker"
)

// newQueue creates a queue per test at GOBWORKER_AWS_ENDPOINT and skips the test without one.
func newQueue(t *testing.T) *sqsqueue.Queue {
	t.Helper()
	q, _ := newQueueWithLimit(t, 0)
	return q
}

// newQueueWithLimit also creates a dead-letter queue when maxReceives is above zero, and returns it.
func newQueueWithLimit(t *testing.T, maxReceives int) (q, dead *sqsqueue.Queue) {
	t.Helper()
	ep := os.Getenv("GOBWORKER_AWS_ENDPOINT")
	if ep == "" || testing.Short() {
		t.Skip("GOBWORKER_AWS_ENDPOINT is not set")
	}
	api := sqs.New(sqs.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(ep),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
	create := func(name string, attributes map[string]string) string {
		out, err := api.CreateQueue(t.Context(), &sqs.CreateQueueInput{QueueName: &name, Attributes: attributes})
		if err != nil {
			t.Fatalf("CreateQueue() error = %v", err)
		}
		t.Cleanup(func() {
			_, _ = api.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl})
		})
		return *out.QueueUrl
	}
	name := fmt.Sprintf("gobworker-test-%016x", rand.Uint64()) //nolint:gosec // names only need to differ between tests
	attributes := map[string]string{"VisibilityTimeout": "30"}
	if maxReceives > 0 {
		deadURL := create(name+"-dead", nil)
		out, err := api.GetQueueAttributes(t.Context(), &sqs.GetQueueAttributesInput{
			QueueUrl: &deadURL, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn},
		})
		if err != nil {
			t.Fatalf("GetQueueAttributes() error = %v", err)
		}
		attributes["RedrivePolicy"] = fmt.Sprintf(`{"deadLetterTargetArn":%q,"maxReceiveCount":%d}`, out.Attributes["QueueArn"], maxReceives)
		dead = sqsqueue.New(api, deadURL)
	}
	url := create(name, attributes)
	q, err := sqsqueue.Resolve(t.Context(), api, name)
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if q.URL() != url {
		t.Fatalf("resolved URL = %s, want %s", q.URL(), url)
	}
	return q, dead
}

func receive(t *testing.T, q *sqsqueue.Queue, wait time.Duration) (worker.Received, bool) {
	t.Helper()
	r, ok, err := q.Receive(t.Context(), wait)
	if err != nil {
		t.Fatalf("Receive() error = %v", err)
	}
	return r, ok
}

func TestQueue_SendAndReceive_Integration(t *testing.T) {
	q := newQueue(t)
	if err := q.Send(t.Context(), []byte(`{"id":"job-1"}`), 0); err != nil {
		t.Fatal(err)
	}
	r, ok := receive(t, q, time.Second)
	if !ok || r.ReceiveCount != 1 || r.ID == "" || string(r.Body) != `{"id":"job-1"}` {
		t.Fatalf("received %+v, %v", r, ok)
	}
	// Visibility 0 makes it receivable again with a higher count.
	if err := q.ChangeVisibility(t.Context(), r, 0); err != nil {
		t.Fatal(err)
	}
	r, ok = receive(t, q, time.Second)
	if !ok || r.ReceiveCount != 2 {
		t.Fatalf("received again = %v, count %d", ok, r.ReceiveCount)
	}
	if err := q.Delete(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	if _, ok := receive(t, q, 0); ok {
		t.Error("received a deleted message")
	}
}

// A requeued message is hidden for the delay and starts its receive count over.
func TestQueue_Requeue_Integration(t *testing.T) {
	q := newQueue(t)
	if err := q.Send(t.Context(), []byte("body"), 0); err != nil {
		t.Fatal(err)
	}
	first, ok := receive(t, q, time.Second)
	if !ok {
		t.Fatal("no message")
	}
	if err := q.ChangeVisibility(t.Context(), first, 0); err != nil {
		t.Fatal(err)
	}
	r, ok := receive(t, q, time.Second)
	if !ok || r.ReceiveCount != 2 {
		t.Fatalf("received again = %v, count %d", ok, r.ReceiveCount)
	}
	const delay = 2 * time.Second
	start := time.Now()
	if err := q.Requeue(t.Context(), r, delay); err != nil {
		t.Fatal(err)
	}
	if _, ok := receive(t, q, time.Second); ok {
		t.Fatal("received during the delay")
	}
	again, ok := receive(t, q, 5*time.Second)
	if !ok {
		t.Fatal("no requeued message")
	}
	if waited := time.Since(start); waited < delay {
		t.Errorf("received after %v, want at least %v", waited, delay)
	}
	if string(again.Body) != "body" || again.ReceiveCount != 1 {
		t.Errorf("requeued %+v", again)
	}
	if err := q.Delete(t.Context(), again); err != nil {
		t.Fatal(err)
	}
	if _, ok := receive(t, q, 0); ok {
		t.Error("the original message is still there")
	}
}

func TestQueue_Conformance_Integration(t *testing.T) {
	queuetest.Run(t, func(t *testing.T, maxReceives int) worker.Queue {
		t.Helper()
		q, _ := newQueueWithLimit(t, maxReceives)
		return q
	})
}

// The conformance cases see only that the message stops coming; this sees where it went.
func TestQueue_ReceivedMaxReceiveCountTimes_MovedToDeadLetterQueue_Integration(t *testing.T) {
	q, dead := newQueueWithLimit(t, 2)
	if err := q.Send(t.Context(), []byte("body"), 0); err != nil {
		t.Fatal(err)
	}
	for want := 1; want <= 2; want++ {
		r, ok := receive(t, q, time.Second)
		if !ok || r.ReceiveCount != want {
			t.Fatalf("received = %v, count %d, want count %d", ok, r.ReceiveCount, want)
		}
		if err := q.ChangeVisibility(t.Context(), r, 0); err != nil {
			t.Fatal(err)
		}
	}

	if r, ok := receive(t, q, time.Second); ok {
		t.Fatalf("received a third time, count %d", r.ReceiveCount)
	}
	if r, ok := receive(t, dead, 5*time.Second); !ok || string(r.Body) != "body" {
		t.Errorf("dead-letter queue gave %+v, %v, want the body", r, ok)
	}
}
