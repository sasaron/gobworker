package gobworker

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
)

// Dispatcher starts jobs. The loop sends the units of long scheduled tasks through it, and Trigger
// and Rerun send their jobs through it, so a caller can route a kind or write through its own
// outbox. Workers call it concurrently.
type Dispatcher[M Message] interface {
	Dispatch(ctx context.Context, m M) error
}

// QueueDispatcher sends each job to the queue Config names for its kind. It opens a queue on the
// first job for it, so a Trigger or Rerun that is refused opens none. It is safe for concurrent use.
type QueueDispatcher[M Message] struct {
	service string
	codec   Codec[M]
	open    func(ctx context.Context, queue string) (Sender, error)
	routes  map[string]string

	mu     sync.Mutex
	opened map[string]*opening
}

// opening is a queue being opened or opened; ready is closed once q or err is set.
type opening struct {
	ready chan struct{}
	q     Sender
	err   error
}

// NewDispatcher routes the job kinds of c, and the trigger kinds of its schedules, to their queues.
// opts must be the value passed to the loop's Deps.Options, since trigger kinds take its
// TriggerPrefix. open is called with the context of the first job for a queue, which ends when that
// Dispatch returns; after a failure it is called again on the next job.
func NewDispatcher[M Message](service string, c Config[M], opts Options, codec Codec[M], open func(ctx context.Context, queue string) (Sender, error)) (*QueueDispatcher[M], error) {
	if service == "" || codec == nil || open == nil {
		return nil, errors.New("gobworker: missing dispatcher dependencies")
	}
	opts = opts.WithDefaults()
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	routes, _, err := c.routes(opts)
	if err != nil {
		return nil, err
	}
	return newQueueDispatcher(service, codec, open, routes), nil
}

func newQueueDispatcher[M Message](service string, codec Codec[M], open func(context.Context, string) (Sender, error), routes map[string]string) *QueueDispatcher[M] {
	return &QueueDispatcher[M]{service: service, codec: codec, open: open, routes: routes, opened: map[string]*opening{}}
}

// Dispatch encodes m and sends it to the queue of its kind.
func (d *QueueDispatcher[M]) Dispatch(ctx context.Context, m M) error {
	kind := m.JobRef().Kind
	queue, ok := d.routes[kind]
	if !ok {
		return fmt.Errorf("gobworker: no queue handles job kind %s", kind)
	}
	body, err := d.codec.Encode(d.service, m)
	if err != nil {
		return err
	}
	q, err := d.sender(ctx, queue)
	if err != nil {
		return fmt.Errorf("gobworker: can't open queue %s: %w", queue, err)
	}
	if err := q.Send(ctx, body, 0); err != nil {
		return fmt.Errorf("gobworker: can't send to queue %s: %w", queue, err)
	}
	return nil
}

// sender opens outside the lock, so a slow open holds up only the jobs for that queue, and each of
// those waits no longer than its own context.
func (d *QueueDispatcher[M]) sender(ctx context.Context, queue string) (Sender, error) {
	d.mu.Lock()
	o, ok := d.opened[queue]
	if !ok {
		o = &opening{ready: make(chan struct{})}
		d.opened[queue] = o
	}
	d.mu.Unlock()
	if ok {
		select {
		case <-o.ready:
			return o.q, o.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	o.q, o.err = d.open(ctx, queue)
	if o.err == nil && o.q == nil {
		o.err = errors.New("open returned no queue")
	}
	if o.err != nil {
		d.mu.Lock()
		delete(d.opened, queue)
		d.mu.Unlock()
	}
	close(o.ready)
	return o.q, o.err
}

// routes maps every job kind and trigger kind to its queue, and returns the job kinds apart.
// Validate keeps a job kind or a schedule on one queue; a job kind that is another queue's trigger
// kind needs opts to be seen.
func (c Config[M]) routes(opts Options) (all, jobs map[string]string, err error) {
	if err := c.Validate(); err != nil {
		return nil, nil, err
	}
	jobs = map[string]string{}
	for _, q := range c.Queues {
		for _, r := range q.Registries {
			for kind := range r.jobs {
				jobs[kind] = q.Name
			}
		}
	}
	all = maps.Clone(jobs)
	for _, q := range c.Queues {
		for _, r := range q.Registries {
			for _, name := range slices.Sorted(maps.Keys(r.periods)) {
				kind := opts.TriggerPrefix + name
				if other, ok := jobs[kind]; ok && other != q.Name {
					return nil, nil, fmt.Errorf("gobworker: job kind %s on queue %s is the trigger kind of schedule %s on queue %s", kind, other, name, q.Name)
				}
				all[kind] = q.Name
			}
		}
	}
	return all, jobs, nil
}
