//declscope:namespace registry

package registry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sasaron/gobworker/internal/job"
)

// scheduledFunc is a short scheduled task; AddScheduledFunc documents it.
type scheduledFunc struct {
	Handler func(ctx context.Context, at time.Time) error
	Lease   time.Duration
}

func (s scheduledFunc) validate() error {
	if s.Handler == nil {
		return errors.New("gobworker: no schedule handler")
	}
	if s.Lease < 0 {
		return fmt.Errorf("gobworker: schedule lease %v is negative", s.Lease)
	}
	return nil
}

// Unit is one job a long scheduled task sends per run. Key tells units of one run apart and may be
// empty when there is one unit. Message carries what RunCodec.Scheduled needs, such as tenant and payload.
type Unit[M job.Message] struct {
	// Key tells units of one run apart.
	Key string
	// Message is passed to RunCodec.Scheduled.
	Message M
}

// scheduledJobs is a long scheduled task; AddScheduledJobs documents it.
type scheduledJobs[M job.Message] struct {
	Kind  string
	Units func(ctx context.Context, at time.Time) ([]Unit[M], error)
}

func (s scheduledJobs[M]) validate() error {
	switch {
	case s.Kind == "":
		return errors.New("gobworker: long scheduled task has no kind")
	case s.Units == nil:
		return errors.New("gobworker: long scheduled task lists no units")
	}
	return nil
}

// spec sends every unit. Sent units are not recorded: a rerun of the run sends them again with the
// same job IDs, and the loop drops those on their terminal items. When one unit can't be sent the
// rest are still sent, and the error fails the attempt; triggerSpec says which periods try again.
func (s scheduledJobs[M]) spec(service, name string, dispatch func(ctx context.Context, m M) error, rc job.RunCodec[M], timeout time.Duration) scheduledFunc {
	return scheduledFunc{
		Handler: func(ctx context.Context, at time.Time) error {
			units, err := s.Units(ctx, at)
			var errs []error
			if err != nil {
				errs = append(errs, fmt.Errorf("gobworker: schedule %s listed units partially: %w", name, err))
			}
			for _, u := range units {
				m := rc.Scheduled(u.Message, service, s.Kind, name, at, u.Key)
				if err := CallWithin(ctx, timeout, func(ctx context.Context) error { return dispatch(ctx, m) }); err != nil {
					errs = append(errs, fmt.Errorf("gobworker: can't send unit %q: %w", u.Key, err))
				}
			}
			return errors.Join(errs...)
		},
	}
}
