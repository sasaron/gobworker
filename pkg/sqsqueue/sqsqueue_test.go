package sqsqueue_test

import (
	"testing"
	"time"

	"github.com/sasaron/gobworker/pkg/gobworker"
	"github.com/sasaron/gobworker/pkg/sqsqueue"
)

// A queue's limits are the SQS maximums.
func TestNew_Limits_SQSMaximums(t *testing.T) {
	want := gobworker.QueueLimits{MaxDelay: 15 * time.Minute, MaxVisibility: 12 * time.Hour, MaxReceiveWait: 20 * time.Second, System: "aws.sqs"}
	if got := sqsqueue.New(nil, "https://sqs.example/q").Limits(); got != want {
		t.Errorf("Limits() = %+v, want %+v", got, want)
	}
}
