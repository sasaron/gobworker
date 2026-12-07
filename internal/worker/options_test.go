package worker_test

import (
	"testing"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

// The loop sets a message's visibility from the lease and next reads the item a heartbeat later, so
// a heartbeat as long as the lease lets the message come back while its job still holds the lease.
func TestNew_HeartbeatNotShorterThanLease_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.Options = worker.Options{Lease: time.Minute, Heartbeat: time.Minute}

	_, err := worker.New(f.deps)
	want := "gobworker: heartbeat 1m0s is not shorter than lease 1m0s"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}
