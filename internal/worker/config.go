package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
)

// config is Deps.Queues with its checks.
type config[M Message] struct {
	Queues []QueueConfig[M]
}

// QueueConfig is one queue a loop reads.
type QueueConfig[M Message] struct {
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
type Part[M Message] struct {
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
type selection[M Message] struct {
	registry *Registry[M]
	jobs     map[string]Spec[M]
	periods  map[string]Period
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

func whole[M Message](r *Registry[M]) selection[M] {
	return selection[M]{registry: r, jobs: r.jobs, periods: r.periods, events: true}
}

func (p Part[M]) selection() selection[M] {
	s := selection[M]{registry: p.Registry, jobs: map[string]Spec[M]{}, periods: map[string]Period{}, events: p.Events}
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

func (s selection[M]) exact() map[string]subscriber {
	if !s.events {
		return nil
	}
	return s.registry.exact
}

func (s selection[M]) prefixes() map[string]subscriber {
	if !s.events {
		return nil
	}
	return s.registry.prefixes
}

// validate requires at least one queue, each with a unique name, a concurrency that is not negative
// and at least one registry or part. Registries of one queue must not share a job kind, a period
// name, an event key or overlapping event key prefixes, since either could take the message. A job
// kind or a schedule must not be on two queues, since the jobs the library sends would have two
// destinations, and one of a registry listed in Parts must not be on none.
func (c config[M]) validate() error {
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
func (c config[M]) validateDestinations() error {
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
func (c config[M]) validateCovered() error {
	var parted []*Registry[M]
	kinds, periods := map[*Registry[M]]map[string]bool{}, map[*Registry[M]]map[string]bool{}
	for _, q := range c.Queues {
		for _, p := range q.Parts {
			if !slices.Contains(parted, p.Registry) {
				parted = append(parted, p.Registry)
			}
		}
		for _, s := range q.selections() {
			if kinds[s.registry] == nil {
				kinds[s.registry], periods[s.registry] = map[string]bool{}, map[string]bool{}
			}
			for kind := range s.jobs {
				kinds[s.registry][kind] = true
			}
			for name := range s.periods {
				periods[s.registry][name] = true
			}
		}
	}
	for _, r := range parted {
		for _, kind := range slices.Sorted(maps.Keys(r.jobs)) {
			if !kinds[r][kind] {
				return fmt.Errorf("gobworker: job kind %s is on no queue, though its registry is", kind)
			}
		}
		for _, name := range slices.Sorted(maps.Keys(r.periods)) {
			if !periods[r][name] {
				return fmt.Errorf("gobworker: schedule %s is on no queue, though its registry is", name)
			}
		}
	}
	return nil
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
	kinds, periods, keys, prefixes map[string]bool
}

// add rejects what s shares with the registries added before, since either could take the message.
func add[M Message](c *contents, s selection[M]) error {
	if c.kinds == nil {
		c.kinds, c.periods, c.keys, c.prefixes = map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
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
	for key := range s.exact() {
		if c.keys[key] {
			return fmt.Errorf("event key %s is in two registries", key)
		}
		c.keys[key] = true
	}
	for p := range s.prefixes() {
		for other := range c.prefixes {
			if strings.HasPrefix(p, other) || strings.HasPrefix(other, p) {
				return fmt.Errorf("event key prefix %s overlaps %s in another registry", p, other)
			}
		}
	}
	for p := range s.prefixes() {
		c.prefixes[p] = true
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

// spec finds the job kind in what any queue handles.
func (c config[M]) spec(kind string) (Spec[M], bool) {
	for _, q := range c.Queues {
		for _, s := range q.selections() {
			if spec, ok := s.jobs[kind]; ok {
				return spec, true
			}
		}
	}
	return Spec[M]{}, false
}

// lane is one configured queue as the loop reads it.
type lane[M Message] struct {
	name        string
	queue       Queue
	limits      QueueLimits
	selections  []selection[M]
	jobs        map[string]Spec[M]
	concurrency int
}

// laneJobs merges the job kinds the lane handles. Units of long scheduled tasks go through dispatch.
func laneJobs[M Message](q QueueConfig[M], dispatch func(ctx context.Context, m M) error, opts Options, service string, rc RunCodec[M], logger *slog.Logger) (map[string]Spec[M], error) {
	jobs := map[string]Spec[M]{}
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
	return jobs, nil
}

// subscriber looks for an exact subscription in every registry before any prefix, as one registry
// does, among the registries whose events the lane handles.
func (ln *lane[M]) subscriber(key string) (subscriber, bool) {
	for _, s := range ln.selections {
		if fn, ok := s.exact()[key]; ok {
			return fn, true
		}
	}
	for _, s := range ln.selections {
		if !s.events {
			continue
		}
		if fn, ok := s.registry.subscriber(key); ok {
			return fn, true
		}
	}
	return nil, false
}
