package gobworker

import (
	"errors"
	"fmt"
	"log/slog"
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
	// Concurrency is how many of the queue's messages are handled at once; zero means 1. With a
	// Deps.Protector, the queues together may handle only one.
	Concurrency int
	// Registries handle the queue's messages. A registry may serve several queues. A job whose kind
	// none of them has is kept until the dead-letter queue takes it.
	Registries []*Registry[M]
}

// Validate requires at least one queue, each with a unique name, a concurrency that is not negative
// and at least one registry. Registries of one queue must not share a job kind, a period name, an
// event key or overlapping event key prefixes, since either could take the message.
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

// slots is how many messages the queues allow in handling at once.
func (c Config[M]) slots() int {
	n := 0
	for _, q := range c.Queues {
		n += max(q.Concurrency, 1)
	}
	return n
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

// laneJobs merges the job kinds of the lane's registries. Units of long scheduled tasks are sent to
// the queue their trigger job came from.
func laneJobs[M Message](q QueueConfig[M], queue Queue, opts Options, service string, c Codec[M], rc RunCodec[M], ids IDs, logger *slog.Logger) (map[string]Spec[M], error) {
	jobs := map[string]Spec[M]{}
	for _, r := range q.Registries {
		rj, err := r.loopJobs(opts, service, queue, c, rc, ids, logger)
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
