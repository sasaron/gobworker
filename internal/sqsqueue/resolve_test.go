package sqsqueue_test

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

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
