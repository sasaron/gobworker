package gobworker

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
)

// Config says which queues a loop reads, how many messages it handles at once on each, and which
// registries handle a queue's messages. Queues are named; Deps.OpenQueue opens them.
type Config[M Message] struct {
	// Queues are read independently: no limit is shared across them and none is read first.
	Queues []QueueConfig[M]
}

// QueueConfig is one queue a loop reads.
type QueueConfig[M Message] struct {
	// Name is passed to Deps.OpenQueue.
	Name string
	// Concurrency is how many of the queue's messages are handled at once; zero means 1.
	Concurrency int
	// Registries handle the queue's messages. A job kind or a schedule is on one queue only, so a
	// registry serves several queues only when it has neither. A job whose kind none of the
	// registries has is kept until the dead-letter queue takes it.
	Registries []*Registry[M]
}

// Validate requires at least one queue, each with a unique name, a concurrency that is not negative
// and at least one registry. Registries of one queue must not share a job kind, a period name, an
// event key or overlapping event key prefixes, since either could take the message. A job kind or a
// schedule must not be on two queues, since the jobs the library sends would have two destinations.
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
	return c.validateDestinations()
}

// validateDestinations gives every job kind and schedule one queue, so that the jobs the library
// sends itself have one destination.
func (c Config[M]) validateDestinations() error {
	kinds, periods := map[string]string{}, map[string]string{}
	for _, q := range c.Queues {
		for _, r := range q.Registries {
			for _, kind := range slices.Sorted(maps.Keys(r.jobs)) {
				if other, ok := kinds[kind]; ok && other != q.Name {
					return fmt.Errorf("gobworker: job kind %s is on queues %s and %s", kind, other, q.Name)
				}
				kinds[kind] = q.Name
			}
			for _, name := range slices.Sorted(maps.Keys(r.periods)) {
				if other, ok := periods[name]; ok && other != q.Name {
					return fmt.Errorf("gobworker: schedule %s is on queues %s and %s", name, other, q.Name)
				}
				periods[name] = q.Name
			}
		}
	}
	return nil
}

func (q QueueConfig[M]) validate() error {
	if q.Concurrency < 0 {
		return fmt.Errorf("concurrency %d is negative", q.Concurrency)
	}
	if len(q.Registries) == 0 {
		return errors.New("no registry")
	}
	kinds, periods, keys, prefixes := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	for i, r := range q.Registries {
		if r == nil {
			return fmt.Errorf("registry %d is nil", i)
		}
		if slices.Contains(q.Registries[:i], r) {
			return fmt.Errorf("registry %d is listed twice", i)
		}
		for kind := range r.jobs {
			if kinds[kind] {
				return fmt.Errorf("job kind %s is in two registries", kind)
			}
			kinds[kind] = true
		}
		for name := range r.periods {
			if periods[name] {
				return fmt.Errorf("schedule %s is in two registries", name)
			}
			periods[name] = true
		}
		for key := range r.exact {
			if keys[key] {
				return fmt.Errorf("event key %s is in two registries", key)
			}
			keys[key] = true
		}
		for p := range r.prefixes {
			for other := range prefixes {
				if strings.HasPrefix(p, other) || strings.HasPrefix(other, p) {
					return fmt.Errorf("event key prefix %s overlaps %s in another registry", p, other)
				}
			}
		}
		for p := range r.prefixes {
			prefixes[p] = true
		}
	}
	return nil
}

// spec finds the job kind in the registries of any queue.
func (c Config[M]) spec(kind string) (Spec[M], bool) {
	for _, q := range c.Queues {
		for _, r := range q.Registries {
			if s, ok := r.jobs[kind]; ok {
				return s, true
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
	registries  []*Registry[M]
	jobs        map[string]Spec[M]
	concurrency int
}

// laneJobs merges the job kinds of the lane's registries. Units of long scheduled tasks go through
// dispatch.
func laneJobs[M Message](q QueueConfig[M], dispatch Dispatcher[M], opts Options, service string, rc RunCodec[M], ids IDs, logger *slog.Logger) (map[string]Spec[M], error) {
	jobs := map[string]Spec[M]{}
	for _, r := range q.Registries {
		rj, err := r.loopJobs(opts, service, dispatch, rc, ids, logger)
		if err != nil {
			return nil, err
		}
		for kind, s := range rj {
			if _, ok := jobs[kind]; ok {
				return nil, fmt.Errorf("gobworker: queue %s: job kind %s is in two registries, as a job kind or a trigger kind", q.Name, kind)
			}
			jobs[kind] = s
		}
	}
	return jobs, nil
}

// subscriber looks for an exact subscription in every registry before any prefix, as one registry does.
func (ln *lane[M]) subscriber(key string) (Subscriber, bool) {
	for _, r := range ln.registries {
		if fn, ok := r.exact[key]; ok {
			return fn, true
		}
	}
	for _, r := range ln.registries {
		if fn, ok := r.subscriber(key); ok {
			return fn, true
		}
	}
	return nil, false
}
