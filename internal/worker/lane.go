package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/registry"
)

// lane is one configured queue as the loop reads it.
//
//declscope:shared
type lane[M job.Message] struct {
	name        string
	queue       job.Queue
	limits      job.QueueLimits
	handlers    *registry.Handlers[M]
	concurrency int
}

//declscope:shared
func newLane[M job.Message](d Deps[M], qc registry.QueueConfig[M], q job.Queue, dispatch func(ctx context.Context, m M) error, opts job.Options, minProtect, maxProtect time.Duration, logger *slog.Logger) (*lane[M], error) {
	handlers, err := registry.NewHandlers(qc, dispatch, opts, d.Service, d.RunCodec, logger)
	if err != nil {
		return nil, err
	}
	limits := q.Limits()
	if err := job.CheckOptions(opts, limits); err != nil {
		return nil, fmt.Errorf("gobworker: queue %s: %w", qc.Name, err)
	}
	for kind, s := range handlers.Jobs {
		if err := job.CheckSpecLimits(s, limits); err != nil {
			return nil, fmt.Errorf("gobworker: queue %s: job kind %s: %w", qc.Name, kind, err)
		}
		if err := checkProtect(s, d.Protector != nil, minProtect, maxProtect); err != nil {
			return nil, fmt.Errorf("gobworker: queue %s: job kind %s: %w", qc.Name, kind, err)
		}
	}
	return &lane[M]{name: qc.Name, queue: q, limits: limits, handlers: handlers, concurrency: max(qc.Concurrency, 1)}, nil
}

// clampDelay keeps d within what the queue accepts.
//
//declscope:shared
func (ln *lane[M]) clampDelay(d time.Duration) time.Duration {
	if ln.limits.MaxDelay > 0 {
		return min(d, ln.limits.MaxDelay)
	}
	return d
}

func checkProtect[M job.Message](s job.Spec[M], hasProtector bool, minimum, maximum time.Duration) error {
	if !hasProtector || s.Protect == 0 {
		return nil
	}
	if (minimum > 0 && s.Protect < minimum) || (maximum > 0 && s.Protect > maximum) {
		return fmt.Errorf("protection %v is outside the protector's %v to %v", s.Protect, minimum, maximum)
	}
	return nil
}
