package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/sasaron/gobworker/internal/job"
)

// Config is Deps.Queues with its checks.
type Config[M job.Message] struct {
	Queues []QueueConfig[M]
}

// QueueConfig is one queue a loop reads.
type QueueConfig[M job.Message] struct {
	// Name is passed to Deps.OpenQueue.
	Name string
	// Concurrency is how many of the queue's messages are handled at once; zero means 1.
	Concurrency int
	// Registries handle the queue's messages, every kind of them. A job kind or a schedule is on one
	// queue only, so a registry serves several queues only when it has neither, or through Parts. A
	// job whose kind none of the registries has is kept until the dead-letter queue takes it.
	Registries []*Registry[M]
	// Parts handle the queue's messages with part of a registry each. Every job kind and schedule of
	// a registry listed in Parts must be on some queue.
	Parts []Part[M]
}

// Part is the part of a registry that one queue handles.
type Part[M job.Message] struct {
	// Registry holds what the part names.
	Registry *Registry[M]
	// Jobs are the job kinds the queue handles.
	Jobs []string
	// Schedules are the scheduled tasks whose trigger jobs the queue handles.
	Schedules []string
	// Events makes the queue handle every event subscription of the registry.
	Events bool
}

// selection is what one queue handles of one registry.
type selection[M job.Message] struct {
	registry *Registry[M]
	jobs     map[string]job.Spec[M]
	periods  map[string]job.Period
	events   bool
}

// selections lists the whole registries and then the parts. validate checks the names of a part
// first; selections leaves out a name its registry does not have.
func (q QueueConfig[M]) selections() []selection[M] {
	out := make([]selection[M], 0, len(q.Registries)+len(q.Parts))
	for _, r := range q.Registries {
		out = append(out, whole(r))
	}
	for _, p := range q.Parts {
		out = append(out, p.selection())
	}
	return out
}

func whole[M job.Message](r *Registry[M]) selection[M] {
	return selection[M]{registry: r, jobs: r.jobs, periods: r.periods, events: true}
}

func (p Part[M]) selection() selection[M] {
	s := selection[M]{registry: p.Registry, jobs: map[string]job.Spec[M]{}, periods: map[string]job.Period{}, events: p.Events}
	for _, kind := range p.Jobs {
		if spec, ok := p.Registry.jobs[kind]; ok {
			s.jobs[kind] = spec
		}
	}
	for _, name := range p.Schedules {
		if period, ok := p.Registry.periods[name]; ok {
			s.periods[name] = period
		}
	}
	return s
}

// Validate requires at least one queue, each with a unique name, a concurrency that is not negative
// and at least one registry or part. Registries of one queue must not share a job kind or a period
// name, since either could take the message; they may share an event key, which goes to each. A job
// kind or a schedule must not be on two queues, since the jobs the library sends would have two
// destinations, and one of a registry listed in Parts must not be on none.
func (c Config[M]) Validate() error {
	if len(c.Queues) == 0 {
		return errors.New("gobworker: no queues configured")
	}
	seen := map[string]bool{}
	for _, q := range c.Queues {
		if q.Name == "" {
			return errors.New("gobworker: queue with no name")
		}
		if seen[q.Name] {
			return fmt.Errorf("gobworker: queue %s configured twice", q.Name)
		}
		seen[q.Name] = true
		if err := q.validate(); err != nil {
			return fmt.Errorf("gobworker: queue %s: %w", q.Name, err)
		}
	}
	if err := c.validateDestinations(); err != nil {
		return err
	}
	return c.validateCovered()
}

// validateDestinations gives every job kind and schedule one queue, so that the jobs the library
// sends itself have one destination.
func (c Config[M]) validateDestinations() error {
	kinds, periods := map[string]string{}, map[string]string{}
	for _, q := range c.Queues {
		for _, s := range q.selections() {
			for _, kind := range slices.Sorted(maps.Keys(s.jobs)) {
				if other, ok := kinds[kind]; ok && other != q.Name {
					return fmt.Errorf("gobworker: job kind %s is on queues %s and %s", kind, other, q.Name)
				}
				kinds[kind] = q.Name
			}
			for _, name := range slices.Sorted(maps.Keys(s.periods)) {
				if other, ok := periods[name]; ok && other != q.Name {
					return fmt.Errorf("gobworker: schedule %s is on queues %s and %s", name, other, q.Name)
				}
				periods[name] = q.Name
			}
		}
	}
	return nil
}

// validateCovered puts every job kind and schedule of a registry listed in Parts on some queue, so
// that Trigger, Rerun and the default dispatcher find a queue for each.
func (c Config[M]) validateCovered() error {
	for _, r := range c.parted() {
		kinds, periods := c.handled(r)
		for _, kind := range slices.Sorted(maps.Keys(r.jobs)) {
			if !kinds[kind] {
				return fmt.Errorf("gobworker: job kind %s is on no queue, though its registry is", kind)
			}
		}
		for _, name := range slices.Sorted(maps.Keys(r.periods)) {
			if !periods[name] {
				return fmt.Errorf("gobworker: schedule %s is on no queue, though its registry is", name)
			}
		}
	}
	return nil
}

// parted lists each registry that some queue takes a part of.
func (c Config[M]) parted() []*Registry[M] {
	var parted []*Registry[M]
	for _, q := range c.Queues {
		for _, p := range q.Parts {
			if !slices.Contains(parted, p.Registry) {
				parted = append(parted, p.Registry)
			}
		}
	}
	return parted
}

// handled is what the queues together handle of r.
func (c Config[M]) handled(r *Registry[M]) (kinds, periods map[string]bool) {
	kinds, periods = map[string]bool{}, map[string]bool{}
	for _, q := range c.Queues {
		for _, s := range q.selections() {
			if s.registry != r {
				continue
			}
			for kind := range s.jobs {
				kinds[kind] = true
			}
			for name := range s.periods {
				periods[name] = true
			}
		}
	}
	return kinds, periods
}

// validate checks each entry before what it adds, so that of two faults the earlier entry's is reported.
func (q QueueConfig[M]) validate() error {
	if q.Concurrency < 0 {
		return fmt.Errorf("concurrency %d is negative", q.Concurrency)
	}
	if len(q.Registries) == 0 && len(q.Parts) == 0 {
		return errors.New("no registry")
	}
	var c contents
	for i, r := range q.Registries {
		if r == nil {
			return fmt.Errorf("registry %d is nil", i)
		}
		if slices.Contains(q.Registries[:i], r) {
			return fmt.Errorf("registry %d is listed twice", i)
		}
		if err := add(&c, whole(r)); err != nil {
			return err
		}
	}
	for i, p := range q.Parts {
		if err := p.validate(); err != nil {
			return fmt.Errorf("part %d: %w", i, err)
		}
		if slices.Contains(q.Registries, p.Registry) || slices.ContainsFunc(q.Parts[:i], func(o Part[M]) bool { return o.Registry == p.Registry }) {
			return fmt.Errorf("part %d: registry is listed twice", i)
		}
		if err := add(&c, p.selection()); err != nil {
			return err
		}
	}
	return nil
}

// contents are what the registries of one queue have added so far.
type contents struct {
	kinds, periods map[string]bool
}

// add rejects a job kind or a schedule s shares with the registries added before, since either
// could take the message. Event keys may be shared.
func add[M job.Message](c *contents, s selection[M]) error {
	if c.kinds == nil {
		c.kinds, c.periods = map[string]bool{}, map[string]bool{}
	}
	for kind := range s.jobs {
		if c.kinds[kind] {
			return fmt.Errorf("job kind %s is in two registries", kind)
		}
		c.kinds[kind] = true
	}
	for name := range s.periods {
		if c.periods[name] {
			return fmt.Errorf("schedule %s is in two registries", name)
		}
		c.periods[name] = true
	}
	return nil
}

// validate requires a registry, at least one thing taken from it, and names the registry has, so
// that a typo is not a kind on no queue.
func (p Part[M]) validate() error {
	if p.Registry == nil {
		return errors.New("no registry")
	}
	if len(p.Jobs) == 0 && len(p.Schedules) == 0 && !p.Events {
		return errors.New("takes nothing from its registry")
	}
	for i, kind := range p.Jobs {
		if _, ok := p.Registry.jobs[kind]; !ok {
			return fmt.Errorf("job kind %s is not in its registry", kind)
		}
		if slices.Contains(p.Jobs[:i], kind) {
			return fmt.Errorf("job kind %s is named twice", kind)
		}
	}
	for i, name := range p.Schedules {
		if _, ok := p.Registry.periods[name]; !ok {
			return fmt.Errorf("schedule %s is not in its registry", name)
		}
		if slices.Contains(p.Schedules[:i], name) {
			return fmt.Errorf("schedule %s is named twice", name)
		}
	}
	return nil
}

// Spec finds the job kind in what any queue handles.
func (c Config[M]) Spec(kind string) (job.Spec[M], bool) {
	for _, q := range c.Queues {
		for _, s := range q.selections() {
			if spec, ok := s.jobs[kind]; ok {
				return spec, true
			}
		}
	}
	return job.Spec[M]{}, false
}

// Routes maps every job kind and trigger kind to its queue, and returns the job kinds apart.
// Validate keeps a job kind or a schedule on one queue; a job kind that is a trigger kind needs opts
// to be seen, on its own queue as on another.
func (c Config[M]) Routes(opts job.Options) (all, jobs map[string]string, err error) {
	if invalid := c.Validate(); invalid != nil {
		return nil, nil, invalid
	}
	jobs = map[string]string{}
	for _, q := range c.Queues {
		for _, s := range q.selections() {
			for kind := range s.jobs {
				jobs[kind] = q.Name
			}
		}
	}
	all = maps.Clone(jobs)
	for _, q := range c.Queues {
		for _, s := range q.selections() {
			for _, name := range slices.Sorted(maps.Keys(s.periods)) {
				kind := opts.TriggerPrefix + name
				other, ok := jobs[kind]
				_, own := s.registry.jobs[kind]
				switch {
				case !ok:
				case other != q.Name:
					return nil, nil, fmt.Errorf("gobworker: job kind %s on queue %s is the trigger kind of schedule %s on queue %s", kind, other, name, q.Name)
				case own:
					return nil, nil, fmt.Errorf("gobworker: job kind %s is also the trigger kind of schedule %s", kind, name)
				default:
					return nil, nil, fmt.Errorf("gobworker: queue %s: job kind %s is in two registries, as a job kind or a trigger kind", q.Name, kind)
				}
				all[kind] = q.Name
			}
		}
	}
	return all, jobs, nil
}

// Periods are the periods of every schedule the queues handle, in configuration order.
func (c Config[M]) Periods() []job.Period {
	var ps []job.Period
	for _, q := range c.Queues {
		for _, s := range q.selections() {
			for _, name := range slices.Sorted(maps.Keys(s.periods)) {
				ps = append(ps, s.periods[name])
			}
		}
	}
	return ps
}

// CheckUnitKinds is for the default dispatcher only: a caller's dispatcher may route a kind elsewhere.
func (c Config[M]) CheckUnitKinds(jobKinds map[string]string) error {
	for _, qc := range c.Queues {
		for _, s := range qc.selections() {
			for _, name := range slices.Sorted(maps.Keys(s.periods)) {
				sj, ok := s.registry.scheduledJobs[name]
				if !ok {
					continue
				}
				if kind := sj.Kind; jobKinds[kind] == "" {
					return fmt.Errorf("gobworker: schedule %s sends units of job kind %s, which no queue handles", name, kind)
				}
			}
		}
	}
	return nil
}

// CloneQueues keeps a caller's later change to the slices from reaching Run.
func CloneQueues[M job.Message](queues []QueueConfig[M]) []QueueConfig[M] {
	queues = slices.Clone(queues)
	for i := range queues {
		queues[i].Registries = slices.Clone(queues[i].Registries)
		queues[i].Parts = slices.Clone(queues[i].Parts)
		for j := range queues[i].Parts {
			p := &queues[i].Parts[j]
			p.Jobs, p.Schedules = slices.Clone(p.Jobs), slices.Clone(p.Schedules)
		}
	}
	return queues
}

// Handlers are what one queue handles, with the zero fields of the job kinds filled.
type Handlers[M job.Message] struct {
	// Jobs are the job kinds, including the trigger kinds of scheduled tasks.
	Jobs       map[string]job.Spec[M]
	selections []selection[M]
}

// NewHandlers merges the job kinds q handles. Units of long scheduled tasks go through dispatch.
func NewHandlers[M job.Message](q QueueConfig[M], dispatch func(ctx context.Context, m M) error, opts job.Options, service string, rc job.RunCodec[M], logger *slog.Logger) (*Handlers[M], error) {
	jobs := map[string]job.Spec[M]{}
	for _, s := range q.selections() {
		sj, err := s.registry.loopJobs(s.jobs, s.periods, opts, service, dispatch, rc, logger)
		if err != nil {
			return nil, err
		}
		for kind, spec := range sj {
			if _, ok := jobs[kind]; ok {
				return nil, fmt.Errorf("gobworker: queue %s: job kind %s is in two registries, as a job kind or a trigger kind", q.Name, kind)
			}
			jobs[kind] = spec
		}
	}
	return &Handlers[M]{Jobs: jobs, selections: q.selections()}, nil
}

// Subscribers lists the one subscriber each registry has for key, in the order of the queue's
// registries and then its parts, among those whose events the queue handles.
func (h *Handlers[M]) Subscribers(key string) []Subscriber {
	var fns []Subscriber
	for _, s := range h.selections {
		if !s.events {
			continue
		}
		if fn, ok := s.registry.subscriber(key); ok {
			fns = append(fns, fn)
		}
	}
	return fns
}
