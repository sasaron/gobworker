package memqueue_test

import (
	"testing"
	"time"

	"github.com/sasaron/gobworker/pkg/gobworker"
	"github.com/sasaron/gobworker/pkg/memqueue"
)

// Without Limits, the queue has the Amazon SQS limits.
func TestNew_NoLimits_SQSLimits(t *testing.T) {
	want := gobworker.QueueLimits{MaxDelay: 15 * time.Minute, MaxVisibility: 12 * time.Hour, MaxReceiveWait: 20 * time.Second, System: "memqueue"}
	if got := memqueue.New(memqueue.Options{}).Limits(); got != want {
		t.Errorf("Limits() = %+v, want %+v", got, want)
	}
}
