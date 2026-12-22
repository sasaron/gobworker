package worker

import (
	"context"
	"fmt"
)

// Concurrency lists each lane of l as name=concurrency, in configuration order.
func Concurrency[M Message](l *Loop[M]) []string {
	var s []string
	for _, ln := range l.lanes {
		s = append(s, fmt.Sprintf("%s=%d", ln.name, ln.concurrency))
	}
	return s
}

func ValidateQueues[M Message](queues []QueueConfig[M]) error {
	return Config[M]{Queues: queues}.Validate()
}

// Start opens the queues of l and checks its job kinds, as Run and Once do first.
func Start[M Message](ctx context.Context, l *Loop[M]) error { return l.start(ctx) }
