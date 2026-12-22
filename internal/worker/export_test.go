//declscope:namespace loop

package worker

import (
	"context"
	"fmt"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/registry"
)

// Concurrency lists each lane of l as name=concurrency, in configuration order.
func Concurrency[M job.Message](l *Loop[M]) []string {
	var s []string
	for _, ln := range l.lanes {
		s = append(s, fmt.Sprintf("%s=%d", ln.name, ln.concurrency))
	}
	return s
}

func ValidateQueues[M job.Message](queues []registry.QueueConfig[M]) error {
	return registry.Config[M]{Queues: queues}.Validate()
}

// Start opens the queues of l and checks its job kinds, as Run and Once do first.
func Start[M job.Message](ctx context.Context, l *Loop[M]) error { return l.start(ctx) }
