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
	opened map[string]Sender
}

// NewDispatcher routes the job kinds of c, and the trigger kinds of its schedules, to their queues.
// opts must be the value passed to the loop's Deps.Options, since trigger kinds take its
// TriggerPrefix. open opens a queue by name.
func NewDispatcher[M Message](service string, c Config[M], opts Options, codec Codec[M], open func(ctx context.Context, queue string) (Sender, error)) (*QueueDispatcher[M], error) {
	if service == "" || codec == nil || open == nil {
		return nil, errors.New("gobworker: missing dispatcher dependencies")
	}
	opts = opts.WithDefaults()
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	routes, err := c.routes(opts)
	if err != nil {
		return nil, err
	}
	return newQueueDispatcher(service, codec, open, routes), nil
}

func newQueueDispatcher[M Message](service string, codec Codec[M], open func(context.Context, string) (Sender, error), routes map[string]string) *QueueDispatcher[M] {
	return &QueueDispatcher[M]{service: service, codec: codec, open: open, routes: routes, opened: map[string]Sender{}}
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

func (d *QueueDispatcher[M]) sender(ctx context.Context, queue string) (Sender, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if q, ok := d.opened[queue]; ok {
		return q, nil
	}
	q, err := d.open(ctx, queue)
	if err == nil && q == nil {
		err = errors.New("open returned no queue")
	}
	if err != nil {
		return nil, err
	}
	d.opened[queue] = q
	return q, nil
}

// routes maps every job kind and trigger kind to its queue. Validate keeps a job kind or a schedule
// on one queue; a job kind that is another queue's trigger kind needs opts to be seen.
func (c Config[M]) routes(opts Options) (map[string]string, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	routes := map[string]string{}
	add := func(kind, queue string) error {
		if other, ok := routes[kind]; ok && other != queue {
			return fmt.Errorf("gobworker: job kind %s is on queues %s and %s", kind, other, queue)
		}
		routes[kind] = queue
		return nil
	}
	for _, q := range c.Queues {
		for _, r := range q.Registries {
			for _, kind := range slices.Sorted(maps.Keys(r.jobs)) {
				if err := add(kind, q.Name); err != nil {
					return nil, err
				}
			}
			for _, name := range slices.Sorted(maps.Keys(r.periods)) {
				if err := add(opts.TriggerPrefix+name, q.Name); err != nil {
					return nil, err
				}
			}
		}
	}
	return routes, nil
}
