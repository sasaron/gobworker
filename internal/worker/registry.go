package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// Subscriber handles one event. It returns nil only when the message may be deleted; an event it
// rejects on purpose is logged and returns nil. An error wrapping ErrUnreadable keeps the message
// as is, any other error extends its visibility. From the loop, ctx is not canceled by the stop
// signal and has no deadline: bound the subscriber's own calls. HandleEvent passes its caller's ctx.
// The loop's workers call subscribers concurrently.
type Subscriber func(ctx context.Context, value any) (Result, error)

// Result's zero value means done. RequeueAfter sends the message again after that wait and deletes
// this one, instead of holding the worker while waiting.
type Result struct {
	// RequeueAfter is the wait before the event is handled again; the loop caps it at the queue's maximum delay.
	RequeueAfter time.Duration
}

// Registry holds the job kinds, subscriptions and scheduled tasks of one service, as registered.
// New fills zero fields from Deps.Options. Finish registering before New: New copies the job kinds
// and scheduled tasks, while the loop reads the subscriptions as it runs. Registration is not safe
// for concurrent use.
type Registry[M Message] struct {
	jobs           map[string]Spec[M]
	exact          map[string]Subscriber
	prefixes       map[string]Subscriber
	periods        map[string]Period
	scheduledFuncs map[string]ScheduledFunc
	scheduledJobs  map[string]ScheduledJobs[M]
}

// NewRegistry takes the periods of the service's scheduled tasks; the scheduler process computes
// scheduled times from the same list.
func NewRegistry[M Message](periods ...Period) *Registry[M] {
	r := &Registry[M]{
		jobs:           map[string]Spec[M]{},
		exact:          map[string]Subscriber{},
		prefixes:       map[string]Subscriber{},
		periods:        map[string]Period{},
		scheduledFuncs: map[string]ScheduledFunc{},
		scheduledJobs:  map[string]ScheduledJobs[M]{},
	}
	for _, p := range periods {
		r.periods[p.Name] = p
	}
	return r
}

// AddJob keeps s as given and returns the errors the checks of s alone find. Checks that need Options or
// the drivers are left to New.
func (r *Registry[M]) AddJob(kind string, s Spec[M]) error {
	if kind == "" {
		return errors.New("gobworker: empty job kind")
	}
	if _, ok := r.jobs[kind]; ok {
		return fmt.Errorf("gobworker: job kind %s registered twice", kind)
	}
	if err := s.validate(); err != nil {
		return fmt.Errorf("gobworker: job kind %s: %w", kind, err)
	}
	r.jobs[kind] = s
	return nil
}

// Spec returns the Spec of kind as registered, before New fills its zero fields.
func (r *Registry[M]) Spec(kind string) (Spec[M], bool) {
	s, ok := r.jobs[kind]
	return s, ok
}

// Subscribe routes events whose key equals key.
func (r *Registry[M]) Subscribe(key string, fn Subscriber) error {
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
func (r *Registry[M]) SubscribePrefix(prefix string, fn Subscriber) error {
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

// AddScheduledFunc adds a short scheduled task. The name must be in the list given to NewRegistry.
func (r *Registry[M]) AddScheduledFunc(name string, s ScheduledFunc) error {
	if err := s.validate(); err != nil {
		return fmt.Errorf("gobworker: schedule %s: %w", name, err)
	}
	if err := r.checkSchedule(name); err != nil {
		return err
	}
	r.scheduledFuncs[name] = s
	return nil
}

// AddScheduledJobs adds a long scheduled task. It shares names with AddScheduledFunc.
func (r *Registry[M]) AddScheduledJobs(name string, s ScheduledJobs[M]) error {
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
	if err := p.validate(); err != nil {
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
// messages from elsewhere, such as AWS Lambda. It returns nil for what the loop would delete
// unhandled: a drop and an invalid body. Without requeueing, RequeueAfter is returned as an error
// for redelivery, and so is a body that is not an event.
func (r *Registry[M]) HandleEvent(ctx context.Context, c Codec[M], body []byte) error {
	env, err := c.Decode(body)
	switch {
	case errors.Is(err, ErrInvalid):
		return nil
	case err != nil:
		return fmt.Errorf("gobworker: unreadable event: %w", err)
	case env.Kind == DropEnvelope:
		return nil
	}
	if env.Kind != EventEnvelope {
		return fmt.Errorf("gobworker: message %s is not an event", env.ID)
	}
	fn, ok := r.subscriber(env.Key)
	if !ok {
		return fmt.Errorf("gobworker: no subscriber for %s", env.Key)
	}
	res, err := fn(ctx, env.Value)
	if err != nil {
		return fmt.Errorf("gobworker: event %s (%s) failed: %w", env.ID, env.Type, err)
	}
	if res.RequeueAfter > 0 {
		return fmt.Errorf("gobworker: event %s (%s) asks to be sent again after %s", env.ID, env.Type, res.RequeueAfter)
	}
	return nil
}

// loopJobs returns the job kinds filled from opts, plus one trigger kind per scheduled task.
func (r *Registry[M]) loopJobs(opts Options, service string, dispatch Dispatcher[M], rc RunCodec[M], ids IDs, logger *slog.Logger) (map[string]Spec[M], error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	if len(r.periods) > 0 && rc == nil {
		return nil, errors.New("gobworker: scheduled tasks need a RunCodec")
	}
	if len(r.scheduledJobs) > 0 && ids == nil {
		return nil, errors.New("gobworker: long scheduled tasks need IDs")
	}
	jobs := make(map[string]Spec[M], len(r.jobs)+len(r.periods))
	for kind, s := range r.jobs {
		s = s.withDefaults(opts)
		if err := s.validate(); err != nil {
			return nil, fmt.Errorf("gobworker: job kind %s: %w", kind, err)
		}
		jobs[kind] = s
	}
	for name, p := range r.periods {
		kind := opts.TriggerPrefix + name
		if _, ok := jobs[kind]; ok {
			return nil, fmt.Errorf("gobworker: job kind %s is also the trigger kind of schedule %s", kind, name)
		}
		s, ok := r.scheduledFuncs[name]
		if !ok {
			s = r.scheduledJobs[name].spec(service, name, dispatch, rc, ids, opts.CallTimeout)
		}
		jobs[kind] = triggerSpec(p, s, opts, rc, logger)
	}
	return jobs, nil
}

// call runs fn under a deadline: the trigger handler's context has none.
func call(ctx context.Context, timeout time.Duration, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return fn(ctx)
}

// retryEvery is the shortest period whose failed runs are retried like other jobs; a daily run's
// next chance is a day away.
const retryEvery = 24 * time.Hour

// triggerSpec runs a scheduled task at the time in its trigger message and finishes the item.
// Short tasks don't watch the stop signal, so they are protected for the longer of the period and
// the timeout; a run must still end within its lease. Failures of shorter periods fail at once and
// leave the work to the next run.
func triggerSpec[M Message](p Period, s ScheduledFunc, o Options, rc RunCodec[M], logger *slog.Logger) Spec[M] {
	protect := max(p.Every, o.Timeout)
	lease := s.Lease
	if lease == 0 {
		lease = o.Lease
	}
	return Spec[M]{Protect: protect, Timeout: protect, Lease: lease, MaxErrors: o.MaxErrors, Backoff: o.Backoff,
		Handler: func(ctx context.Context, t *Task[M]) error {
			v, err := rc.ScheduledAt(t.Message)
			if err != nil {
				return Permanent(fmt.Errorf("%w: schedule %s: %w", ErrInvalid, p.Name, err))
			}
			at, err := o.parse(p, v)
			if err != nil {
				return Permanent(err)
			}
			if herr := s.Handler(ctx, at); herr != nil {
				err := fmt.Errorf("gobworker: schedule %s (%s): %w", p.Name, o.format(at), herr)
				if p.Every >= retryEvery {
					return err
				}
				return Permanent(err)
			}
			if err := call(ctx, o.CallTimeout, t.Finalize); err != nil {
				return err
			}
			if err := call(ctx, o.CallTimeout, func(ctx context.Context) error { return t.Finish(ctx, "") }); err != nil {
				return err
			}
			logger.InfoContext(ctx, "finished scheduled task", "schedule", p.Name, "scheduled_at", o.format(at))
			return nil
		}}
}
