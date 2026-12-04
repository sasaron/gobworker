package gobworker

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ScheduledFunc is a short scheduled task. Handler gets the scheduled time and finishes the work
// itself. How often it runs is in the Period of the same name.
type ScheduledFunc struct {
	// Handler gets the scheduled time in Options.Location. ctx is the trigger job's Codec.Context.
	Handler func(ctx context.Context, at time.Time) error
	// Lease is how long a run holds its trigger job, as Spec.Lease; zero takes Options.Lease. The
	// handler writes no checkpoint, so the lease is not extended: a run must end within it, or
	// another worker runs the same period again. New checks it against the queue's limits.
	Lease time.Duration
}

// Validate requires a handler and rejects a negative lease.
func (s ScheduledFunc) Validate() error {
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
type Unit[M Message] struct {
	// Key tells units of one run apart.
	Key string
	// Message is passed to RunCodec.Scheduled.
	Message M
}

// ScheduledJobs is a long scheduled task: per run, it sends one job of Kind per unit to its own queue.
// Units that come back with an error are still sent, and then the error is returned. How often it
// runs is in the Period of the same name.
type ScheduledJobs[M Message] struct {
	// Kind is the job kind each unit is sent as.
	Kind string
	// Units lists the units of the run at the scheduled time. ctx is the trigger job's Codec.Context.
	Units func(ctx context.Context, at time.Time) ([]Unit[M], error)
}

// Validate requires a kind and a unit lister.
func (s ScheduledJobs[M]) Validate() error {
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
// rest are still sent, and the error makes the run retry.
func (s ScheduledJobs[M]) spec(service, name string, q Sender, c Codec[M], rc RunCodec[M], ids IDs, timeout time.Duration) ScheduledFunc {
	return ScheduledFunc{
		Handler: func(ctx context.Context, at time.Time) error {
			units, err := s.Units(ctx, at)
			var errs []error
			if err != nil {
				errs = append(errs, fmt.Errorf("gobworker: schedule %s listed units partially: %w", name, err))
			}
			for _, u := range units {
				jobID := ids.Scheduled(service, s.Kind, name, at, u.Key)
				body, err := c.Encode(service, rc.Scheduled(u.Message, jobID, s.Kind, name))
				if err != nil {
					errs = append(errs, fmt.Errorf("gobworker: can't encode unit %q: %w", u.Key, err))
					continue
				}
				if err := call(ctx, timeout, func(ctx context.Context) error { return q.Send(ctx, body, 0) }); err != nil {
					errs = append(errs, fmt.Errorf("gobworker: can't send unit %q: %w", u.Key, err))
				}
			}
			return errors.Join(errs...)
		},
	}
}
