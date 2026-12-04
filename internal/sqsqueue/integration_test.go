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

	"github.com/sasaron/gobworker/internal/sqsqueue"
	"github.com/sasaron/gobworker/internal/worker"
)

// newQueue creates a queue per test at GOBWORKER_AWS_ENDPOINT and skips the test without one.
func newQueue(t *testing.T) *sqsqueue.Queue {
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
	name := fmt.Sprintf("gobworker-test-%016x", rand.Uint64()) //nolint:gosec // names only need to differ between tests
	out, err := api.CreateQueue(t.Context(), &sqs.CreateQueueInput{
		QueueName:  &name,
		Attributes: map[string]string{"VisibilityTimeout": "30"},
	})
	if err != nil {
		t.Fatalf("CreateQueue() error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = api.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl})
	})
	q, err := sqsqueue.Resolve(t.Context(), api, name)
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if q.URL() != *out.QueueUrl {
		t.Fatalf("resolved URL = %s, want %s", q.URL(), *out.QueueUrl)
	}
	return q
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
