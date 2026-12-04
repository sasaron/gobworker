package gobworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"
)

// TriggerEnv is what Trigger needs. Trigger runs in the scheduler process, which opens only the
// store and the queue.
type TriggerEnv[M Message] struct {
	// Service is passed to IDs and Codec.Encode.
	Service string
	// Periods is the same list the service's registry takes.
	Periods []Period
	// Options must be the value passed to the loop's Deps.Options.
	Options Options
	// Codec writes the trigger job.
	Codec Codec[M]
	// RunCodec builds the trigger job.
	RunCodec RunCodec[M]
	// IDs derives the trigger job's ID.
	IDs IDs
	// Store is read to refuse finished runs, after the arguments are checked.
	Store Getter[M]
	// Queue opens the queue, only after every check passes, so wrong arguments touch no queue.
	Queue func(ctx context.Context) (Sender, error)
	// Clock is the system clock when nil.
	Clock Clock
	// Logger is slog.Default() when nil.
	Logger *slog.Logger
}

// IsTrigger reports whether args start a scheduled run.
func IsTrigger(args []string) bool {
	return len(args) > 0 && args[0] == "schedule"
}

// Trigger reads "schedule <name> [<scheduled time> [--attempt <n>]]" and sends the job that runs the
// scheduled task once. Without a time it runs the period that contains now. A given time must have
// come and must not be terminal (a failed run may be retried with --attempt); otherwise a manual run
// would be silently dropped, or a future run would drop the regular one under the same job ID.
func Trigger[M Message](ctx context.Context, args []string, e TriggerEnv[M]) error {
	if e.Service == "" || e.Codec == nil || e.RunCodec == nil || e.IDs == nil || e.Store == nil || e.Queue == nil {
		return errors.New("gobworker: missing trigger dependencies")
	}
	e.Clock, e.Logger = orClock(e.Clock), orLogger(e.Logger)
	opts := e.Options.WithDefaults()
	if err := opts.Validate(); err != nil {
		return err
	}
	req, err := parseTrigger(args)
	if err != nil {
		return err
	}
	p, err := lookupPeriod(e.Periods, req.name)
	if err != nil {
		return err
	}
	now := e.Clock.Now()
	at := opts.floor(p, now)
	if req.at != "" {
		given, err := opts.parse(p, req.at)
		if err != nil {
			return err
		}
		if given.After(at) {
			return fmt.Errorf("gobworker: scheduled time %s has not come", req.at)
		}
		// Past the retention the item is gone, and a finished run would run again.
		if given.Before(now.Add(-opts.Retention)) {
			return fmt.Errorf("gobworker: scheduled time %s is older than the item retention %v", req.at, opts.Retention)
		}
		if req.attempt > 0 {
			if err := checkRetryable(ctx, e, opts, p, given, req.attempt, now); err != nil {
				return err
			}
		}
		if err := checkNotFinished(ctx, e, opts, p, given, req.attempt); err != nil {
			return err
		}
		at = given
	}
	m, err := triggerMessage(e, opts, p.Name, at, req.attempt)
	if err != nil {
		return err
	}
	ref := m.JobRef()
	body, err := e.Codec.Encode(e.Service, m)
	if err != nil {
		return err
	}
	sctx, cancel := context.WithTimeout(ctx, opts.CallTimeout)
	defer cancel()
	q, err := e.Queue(sctx)
	if err != nil {
		return fmt.Errorf("gobworker: can't open the queue for schedule %s: %w", p.Name, err)
	}
	if err := q.Send(sctx, body, 0); err != nil {
		return fmt.Errorf("gobworker: can't send schedule %s: %w", p.Name, err)
	}
	e.Logger.InfoContext(ctx, "sent scheduled task", "schedule", p.Name, "scheduled_at", opts.format(at),
		"attempt", req.attempt, "job_id", ref.ID)
	return nil
}

func triggerMessage[M Message](e TriggerEnv[M], opts Options, name string, at time.Time, attempt int) (M, error) {
	return e.RunCodec.Trigger(e.IDs.Trigger(e.Service, name, at, attempt), opts.TriggerPrefix+name, name, opts.format(at))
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

func lookupPeriod(periods []Period, name string) (Period, error) {
	for _, p := range periods {
		if p.Name == name {
			return p, p.Validate()
		}
	}
	return Period{}, fmt.Errorf("gobworker: schedule %s is not in the list", name)
}

// checkRetryable allows --attempt only for daily runs whose previous attempt failed, within the
// retry window. Shorter periods leave the work to the next run. Past the window, writes the earlier
// attempt finished would be repeated without the protection the window stands for.
func checkRetryable[M Message](ctx context.Context, e TriggerEnv[M], opts Options, p Period, at time.Time, attempt int, now time.Time) error {
	if p.Every < retryEvery {
		return fmt.Errorf("gobworker: schedule %s runs every %v and is not retried by attempt", p.Name, p.Every)
	}
	if at.Before(now.Add(-opts.RetryWindow)) {
		return fmt.Errorf("gobworker: scheduled time %s is older than the retry window %v", opts.format(at), opts.RetryWindow)
	}
	it, err := runItem(ctx, e, opts, p, at, attempt-1)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("gobworker: %s at %s has no attempt %d", p.Name, opts.format(at), attempt-1)
	}
	if err != nil {
		return err
	}
	if it.Status != StatusFailed {
		return fmt.Errorf("gobworker: %s at %s attempt %d is %s, not failed", p.Name, opts.format(at), attempt-1, it.Status)
	}
	return nil
}

// checkNotFinished rejects a terminal run; the loop would drop a request with the same job ID.
func checkNotFinished[M Message](ctx context.Context, e TriggerEnv[M], opts Options, p Period, at time.Time, attempt int) error {
	it, err := runItem(ctx, e, opts, p, at, attempt)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if it.Status.Terminal() {
		return fmt.Errorf("%w: %s at %s attempt %d is %s", ErrFinished, p.Name, opts.format(at), attempt, it.Status)
	}
	return nil
}

func runItem[M Message](ctx context.Context, e TriggerEnv[M], opts Options, p Period, at time.Time, attempt int) (Item[M], error) {
	m, err := triggerMessage(e, opts, p.Name, at, attempt)
	if err != nil {
		return Item[M]{}, err
	}
	ref := m.JobRef()
	gctx, cancel := context.WithTimeout(ctx, opts.CallTimeout)
	defer cancel()
	return e.Store.Get(gctx, ref.Partition, ref.ID)
}
