package worker_test

import (
	"testing"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/worker"
)

func TestNew_HeartbeatNotShorterThanLease_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.Options = job.Options{Lease: time.Minute, Heartbeat: time.Minute}

	_, err := worker.New(f.deps)
	want := "gobworker: heartbeat 1m0s is not shorter than lease 1m0s"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}
