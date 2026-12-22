// Package registry holds the job kinds, event subscriptions and scheduled tasks of a service, and
// checks which queue handles each of them.
package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/sasaron/gobworker/internal/job"
)

// Subscriber handles one event; Subscribe documents its contract.
type Subscriber = func(ctx context.Context, value any) (requeueAfter time.Duration, err error)

// Registry holds the job kinds, subscriptions and scheduled tasks of one service, as registered.
// Run fills zero fields from Deps.Options. Finish registering before New: New routes the job kinds
// and Run copies them and the scheduled tasks, while the loop reads the subscriptions as it runs. Registration is not safe
// for concurrent use.
type Registry[M job.Message] struct {
	//declscope:shared
	jobs     map[string]job.Spec[M]
	exact    map[string]Subscriber
	prefixes map[string]Subscriber
	//declscope:shared
	periods        map[string]job.Period
	scheduledFuncs map[string]scheduledFunc
	//declscope:shared
	scheduledJobs map[string]scheduledJobs[M]
}

// New takes the periods of the service's scheduled tasks; the scheduler process computes
// scheduled times from the same list.
func New[M job.Message](periods ...job.Period) *Registry[M] {
	r := &Registry[M]{
		jobs:           map[string]job.Spec[M]{},
		exact:          map[string]Subscriber{},
		prefixes:       map[string]Subscriber{},
		periods:        map[string]job.Period{},
		scheduledFuncs: map[string]scheduledFunc{},
		scheduledJobs:  map[string]scheduledJobs[M]{},
	}
	for _, p := range periods {
		r.periods[p.Name] = p
	}
	return r
}

// AddJob keeps s as given and returns the errors the checks of s alone find. Checks that need Options or
// the drivers are left to New and Run.
func (r *Registry[M]) AddJob(kind string, s job.Spec[M]) error {
	if kind == "" {
		return errors.New("gobworker: empty job kind")
	}
	if _, ok := r.jobs[kind]; ok {
		return fmt.Errorf("gobworker: job kind %s registered twice", kind)
	}
	if err := job.CheckSpec(s); err != nil {
		return fmt.Errorf("gobworker: job kind %s: %w", kind, err)
	}
	r.jobs[kind] = s
	return nil
}

// Spec returns the Spec of kind as registered, before Run fills its zero fields.
func (r *Registry[M]) Spec(kind string) (job.Spec[M], bool) {
	s, ok := r.jobs[kind]
	return s, ok
}

// Subscribe routes events whose key equals key to fn. fn returns a nil error only when the message
// may be deleted; an event it rejects on purpose is logged and returns nil. An error wrapping
// ErrUnreadable keeps the message as is, any other error extends its visibility. A positive
// requeueAfter sends the message again after that wait, capped at the queue's maximum delay, and
// deletes this one instead of holding the worker. From the loop, ctx is not canceled by the stop
// signal and has no deadline: bound fn's own calls. HandleEvent passes its caller's ctx. The loop's
// workers call subscribers concurrently. When several registries of a queue subscribe to an
// event, the loop calls each in turn, and one failure redelivers the event to all of them.
func (r *Registry[M]) Subscribe(key string, fn func(ctx context.Context, value any) (requeueAfter time.Duration, err error)) error {
	if key == "" {
		return errors.New("gobworker: empty event key")
	}
	if fn == nil {
		return fmt.Errorf("gobworker: event key %s has no subscriber", key)
	}
	if _, ok := r.exact[key]; ok {
		return fmt.Errorf("gobworker: event key %s registered twice", key)
	}
	r.exact[key] = fn
	return nil
}

// SubscribePrefix routes events whose key starts with prefix and has no exact subscription. A
// prefix that overlaps another is rejected, since either could take the event.
// fn is as in Subscribe.
func (r *Registry[M]) SubscribePrefix(prefix string, fn func(ctx context.Context, value any) (requeueAfter time.Duration, err error)) error {
	if prefix == "" {
		return errors.New("gobworker: empty event key prefix")
	}
	if fn == nil {
		return fmt.Errorf("gobworker: event key prefix %s has no subscriber", prefix)
	}
	for p := range r.prefixes {
		if strings.HasPrefix(p, prefix) || strings.HasPrefix(prefix, p) {
			return fmt.Errorf("gobworker: event key prefix %s overlaps %s", prefix, p)
		}
	}
	r.prefixes[prefix] = fn
	return nil
}

// Subscribed reports whether an event with key has a subscriber, as Spec does for a job kind.
func (r *Registry[M]) Subscribed(key string) bool {
	_, ok := r.subscriber(key)
	return ok
}

//declscope:shared
func (r *Registry[M]) subscriber(key string) (Subscriber, bool) {
	if fn, ok := r.exact[key]; ok {
		return fn, true
	}
	for p, fn := range r.prefixes {
		if strings.HasPrefix(key, p) {
			return fn, true
		}
	}
	return nil, false
}

// AddScheduledFunc adds a short scheduled task. The name must be in the list given to NewRegistry,
// whose Period says how often it runs. fn gets the scheduled time in Options.Location and finishes
// the work itself; ctx is the trigger job's Codec.Context. lease is how long a run holds its
// trigger job, as Spec.Lease; zero takes Options.Lease. fn writes no checkpoint, so the lease is
// not extended: a run must end within it, or another worker runs the same period again. Run checks
// it against the queue's limits.
func (r *Registry[M]) AddScheduledFunc(name string, lease time.Duration, fn func(ctx context.Context, at time.Time) error) error {
	s := scheduledFunc{Handler: fn, Lease: lease}
	if err := s.validate(); err != nil {
		return fmt.Errorf("gobworker: schedule %s: %w", name, err)
	}
	if err := r.checkSchedule(name); err != nil {
		return err
	}
	r.scheduledFuncs[name] = s
	return nil
}

// AddScheduledJobs adds a long scheduled task, which shares names with AddScheduledFunc. Per run, it
// sends one job of kind per unit that units lists, through Deps.Dispatch, by default to the queue
// Deps.Queues names for kind. Units that come back with an error are still sent, and then the error
// is returned. ctx is the trigger job's Codec.Context.
func (r *Registry[M]) AddScheduledJobs(name, kind string, units func(ctx context.Context, at time.Time) ([]Unit[M], error)) error {
	s := scheduledJobs[M]{Kind: kind, Units: units}
	if err := s.validate(); err != nil {
		return fmt.Errorf("gobworker: schedule %s: %w", name, err)
	}
	if err := r.checkSchedule(name); err != nil {
		return err
	}
	r.scheduledJobs[name] = s
	return nil
}

func (r *Registry[M]) checkSchedule(name string) error {
	p, ok := r.periods[name]
	if !ok {
		return fmt.Errorf("gobworker: schedule %s is not in the list", name)
	}
	if err := job.CheckPeriod(p); err != nil {
		return fmt.Errorf("gobworker: schedule %s: %w", name, err)
	}
	_, short := r.scheduledFuncs[name]
	_, long := r.scheduledJobs[name]
	if short || long {
		return fmt.Errorf("gobworker: schedule %s registered twice", name)
	}
	return nil
}

// Validate checks that every listed scheduled task has a handler. A missing one would leave its
// trigger jobs in the queue as a kind without a handler.
func (r *Registry[M]) Validate() error {
	for name := range r.periods {
		_, short := r.scheduledFuncs[name]
		_, long := r.scheduledJobs[name]
		if !short && !long {
			return fmt.Errorf("gobworker: schedule %s has no handler", name)
		}
	}
	return nil
}

// HandleEvent hands one queue body to its subscriber, for a function that receives queue
// messages from elsewhere, such as AWS Lambda. It returns nil for a drop, and an error wrapping
// ErrInvalid for a body the loop would count and delete, which the caller does in its place.
// Without requeueing, a requeueAfter is returned as an error for redelivery, and so is a body that
// is not an event.
func (r *Registry[M]) HandleEvent(ctx context.Context, c job.Codec[M], body []byte) error {
	env, ok, err := job.DecodeEvent(c, body)
	if err != nil || !ok {
		return err
	}
	fn, ok := r.subscriber(env.Key)
	if !ok {
		return fmt.Errorf("gobworker: no subscriber for %s", env.Key)
	}
	after, err := fn(ctx, env.Value)
	if err != nil {
		return fmt.Errorf("gobworker: event %s (%s) failed: %w", env.ID, env.Type, err)
	}
	if after > 0 {
		return fmt.Errorf("gobworker: event %s (%s) asks to be sent again after %s", env.ID, env.Type, after)
	}
	return nil
}

// loopJobs returns the given job kinds of r filled from opts, plus one trigger kind per given
// scheduled task.
//
//declscope:shared
func (r *Registry[M]) loopJobs(kinds map[string]job.Spec[M], periods map[string]job.Period, opts job.Options, service string, dispatch func(ctx context.Context, m M) error, rc job.RunCodec[M], logger *slog.Logger) (map[string]job.Spec[M], error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	if len(periods) > 0 && rc == nil {
		return nil, errors.New("gobworker: scheduled tasks need a RunCodec")
	}
	jobs := make(map[string]job.Spec[M], len(kinds)+len(periods))
	for kind, s := range kinds {
		s = job.FillSpec(s, opts)
		if err := job.CheckSpec(s); err != nil {
			return nil, fmt.Errorf("gobworker: job kind %s: %w", kind, err)
		}
		jobs[kind] = s
	}
	for name, p := range periods {
		kind := opts.TriggerPrefix + name
		if _, ok := jobs[kind]; ok {
			return nil, fmt.Errorf("gobworker: job kind %s is also the trigger kind of schedule %s", kind, name)
		}
		s, ok := r.scheduledFuncs[name]
		if !ok {
			s = r.scheduledJobs[name].spec(service, name, dispatch, rc, opts.CallTimeout)
		}
		jobs[kind] = triggerSpec(p, s, opts, rc, logger)
	}
	return jobs, nil
}

// CallWithin runs fn under a deadline: the trigger handler's context has none.
func CallWithin(ctx context.Context, timeout time.Duration, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return fn(ctx)
}

// Retried reports whether a failed run of p is retried like other jobs. Only a daily run is, since its
// next chance is a day away.
func Retried(p job.Period) bool { return p.Every >= 24*time.Hour }

// triggerSpec runs a scheduled task at the time in its trigger message and finishes the item.
// Short tasks don't watch the stop signal, so they are protected for the longer of the period and
// the timeout; a run must still end within its lease. Failures of shorter periods fail at once and
// leave the work to the next run.
func triggerSpec[M job.Message](p job.Period, s scheduledFunc, o job.Options, rc job.RunCodec[M], logger *slog.Logger) job.Spec[M] {
	protect := max(p.Every, o.Timeout)
	lease := s.Lease
	if lease == 0 {
		lease = o.Lease
	}
	return job.Spec[M]{
		Protect: protect, Timeout: protect, Lease: lease, MaxErrors: o.MaxErrors, Backoff: o.Backoff,
		Handler: func(ctx context.Context, t *job.Task[M]) error {
			v, err := rc.ScheduledAt(t.Message)
			if err != nil {
				return job.Permanent(fmt.Errorf("%w: schedule %s: %w", job.ErrInvalid, p.Name, err))
			}
			at, err := job.ParseTime(o, p, v)
			if err != nil {
				return job.Permanent(err)
			}
			if herr := s.Handler(ctx, at); herr != nil {
				err := fmt.Errorf("gobworker: schedule %s (%s): %w", p.Name, job.FormatTime(o, at), herr)
				if Retried(p) {
					return err
				}
				return job.Permanent(err)
			}
			if err := CallWithin(ctx, o.CallTimeout, t.Finalize); err != nil {
				return err
			}
			if err := CallWithin(ctx, o.CallTimeout, func(ctx context.Context) error { return t.Finish(ctx, "") }); err != nil {
				return err
			}
			logger.InfoContext(ctx, "finished scheduled task", "schedule", p.Name, "scheduled_at", job.FormatTime(o, at))
			return nil
		},
	}
}
