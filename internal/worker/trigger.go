package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/registry"
)

// triggerEnv is what Trigger takes from the loop.
type triggerEnv[M job.Message] struct {
	Service  string
	Periods  []job.Period
	Options  job.Options
	RunCodec job.RunCodec[M]
	Store    job.Store[M]
	Dispatch func(ctx context.Context, m M) error
	Now      func() time.Time
	Logger   *slog.Logger
}

// Trigger reads "schedule <name> [<scheduled time> [--attempt <n>]]" and sends the job that runs the
// scheduled task once. Without a time it runs the period that contains now. A given time must have
// come and must not be terminal (a failed run may be retried with --attempt); otherwise a manual run
// would be silently dropped, or a future run would drop the regular one under the same job ID.
// The scheduler process may build its registries with periods alone, without handlers, so that it
// opens neither the store's other users nor the services the handlers call.
func (l *Loop[M]) Trigger(ctx context.Context, args []string) error {
	return trigger(ctx, args, triggerEnv[M]{
		Service: l.service, Periods: l.config.Periods(), Options: l.opts, RunCodec: l.runCodec,
		Store: l.store, Dispatch: l.dispatch, Now: l.now, Logger: l.logger,
	})
}

func trigger[M job.Message](ctx context.Context, args []string, e triggerEnv[M]) error {
	if e.RunCodec == nil {
		return errors.New("gobworker: missing trigger dependencies")
	}
	opts := e.Options
	req, err := parseTrigger(args)
	if err != nil {
		return err
	}
	p, err := lookupPeriod(e.Periods, req.name)
	if err != nil {
		return err
	}
	now := e.Now()
	at := job.FloorTime(opts, p, now)
	if req.at != "" {
		if at, err = givenTime(ctx, e, p, req, at, now); err != nil {
			return err
		}
	}
	m, err := triggerMessage(e, opts, p.Name, at, req.attempt)
	if err != nil {
		return err
	}
	ref := m.JobRef()
	if err := registry.CallWithin(ctx, opts.CallTimeout, func(ctx context.Context) error { return e.Dispatch(ctx, m) }); err != nil {
		return fmt.Errorf("gobworker: can't send schedule %s: %w", p.Name, err)
	}
	e.Logger.InfoContext(ctx, "sent scheduled task", "schedule", p.Name, "scheduled_at", job.FormatTime(opts, at),
		"attempt", req.attempt, "job_id", ref.ID)
	return nil
}

func givenTime[M job.Message](ctx context.Context, e triggerEnv[M], p job.Period, req triggerRequest, latest, now time.Time) (time.Time, error) {
	opts := e.Options
	given, err := job.ParseTime(opts, p, req.at)
	if err != nil {
		return time.Time{}, err
	}
	if given.After(latest) {
		return time.Time{}, fmt.Errorf("gobworker: scheduled time %s has not come", req.at)
	}
	// Past the retention the item is gone, and a finished run would run again.
	if given.Before(now.Add(-opts.Retention)) {
		return time.Time{}, fmt.Errorf("gobworker: scheduled time %s is older than the item retention %v", req.at, opts.Retention)
	}
	if req.attempt > 0 {
		if err := checkRetryable(ctx, e, opts, p, given, req.attempt, now); err != nil {
			return time.Time{}, err
		}
	}
	if err := checkNotFinished(ctx, e, opts, p, given, req.attempt); err != nil {
		return time.Time{}, err
	}
	return given, nil
}

func triggerMessage[M job.Message](e triggerEnv[M], opts job.Options, name string, at time.Time, attempt int) (M, error) {
	return e.RunCodec.Trigger(e.Service, opts.TriggerPrefix+name, name, at, attempt, job.FormatTime(opts, at))
}

type triggerRequest struct {
	name    string
	at      string
	attempt int
}

func parseTrigger(args []string) (triggerRequest, error) {
	bad := fmt.Errorf("gobworker: can't read arguments %q; expected schedule <name> [<scheduled time> [--attempt <n>]]", args)
	if len(args) < 2 || args[0] != "schedule" {
		return triggerRequest{}, bad
	}
	switch len(args) {
	case 2:
		return triggerRequest{name: args[1]}, nil
	case 3:
		return triggerRequest{name: args[1], at: args[2]}, nil
	case 5:
		n, err := strconv.Atoi(args[4])
		if args[3] != "--attempt" || err != nil || n < 1 {
			return triggerRequest{}, bad
		}
		return triggerRequest{name: args[1], at: args[2], attempt: n}, nil
	default:
		return triggerRequest{}, bad
	}
}

func lookupPeriod(periods []job.Period, name string) (job.Period, error) {
	for _, p := range periods {
		if p.Name == name {
			return p, job.CheckPeriod(p)
		}
	}
	return job.Period{}, fmt.Errorf("gobworker: schedule %s is not in the list", name)
}

// checkRetryable allows --attempt only for daily runs whose previous attempt failed, within the
// retry window. Shorter periods leave the work to the next run. Past the window, writes the earlier
// attempt finished would be repeated without the protection the window stands for.
func checkRetryable[M job.Message](ctx context.Context, e triggerEnv[M], opts job.Options, p job.Period, at time.Time, attempt int, now time.Time) error {
	if !registry.Retried(p) {
		return fmt.Errorf("gobworker: schedule %s runs every %v and is not retried by attempt", p.Name, p.Every)
	}
	if at.Before(now.Add(-opts.RetryWindow)) {
		return fmt.Errorf("gobworker: scheduled time %s is older than the retry window %v", job.FormatTime(opts, at), opts.RetryWindow)
	}
	it, err := runItem(ctx, e, opts, p, at, attempt-1)
	if errors.Is(err, job.ErrNotFound) {
		return fmt.Errorf("gobworker: %s at %s has no attempt %d", p.Name, job.FormatTime(opts, at), attempt-1)
	}
	if err != nil {
		return err
	}
	if it.Status != job.StatusFailed {
		return fmt.Errorf("gobworker: %s at %s attempt %d is %s, not failed", p.Name, job.FormatTime(opts, at), attempt-1, it.Status)
	}
	return nil
}

// checkNotFinished rejects a terminal run; the loop would drop a request with the same job ID.
func checkNotFinished[M job.Message](ctx context.Context, e triggerEnv[M], opts job.Options, p job.Period, at time.Time, attempt int) error {
	it, err := runItem(ctx, e, opts, p, at, attempt)
	if errors.Is(err, job.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if it.Status.Terminal() {
		return fmt.Errorf("%w: %s at %s attempt %d is %s", job.ErrFinished, p.Name, job.FormatTime(opts, at), attempt, it.Status)
	}
	return nil
}

func runItem[M job.Message](ctx context.Context, e triggerEnv[M], opts job.Options, p job.Period, at time.Time, attempt int) (job.Item[M], error) {
	m, err := triggerMessage(e, opts, p.Name, at, attempt)
	if err != nil {
		return job.Item[M]{}, err
	}
	ref := m.JobRef()
	gctx, cancel := context.WithTimeout(ctx, opts.CallTimeout)
	defer cancel()
	return e.Store.Get(gctx, ref.Partition, ref.ID)
}
