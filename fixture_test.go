package gobworker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/sasaron/gobworker"
	"github.com/sasaron/gobworker/memqueue"
	"github.com/sasaron/gobworker/memstore"
)

const service = "reports"

var t0 = time.Date(2026, 9, 27, 10, 0, 0, 0, time.UTC)

// receiveVisibility is the queue's visibility on receive, apart from every value the loop sets.
const receiveVisibility = 17 * time.Second

var errBoom = errors.New("boom")

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// queue wraps memqueue to fake receive counts.
type queue struct {
	*memqueue.Queue
	mu     sync.Mutex
	counts map[string]int
}

func (q *queue) Receive(ctx context.Context, wait time.Duration) (gobworker.Received, bool, error) {
	r, ok, err := q.Queue.Receive(ctx, wait)
	q.mu.Lock()
	defer q.mu.Unlock()
	if n, set := q.counts[r.ID]; ok && set {
		r.ReceiveCount = n
	}
	return r, ok, err
}

// store wraps memstore to fail chosen operations and record calls.
type store struct {
	*memstore.Store[msg]
	mu    sync.Mutex
	calls []string
	fail  map[string]error
}

func (s *store) record(op string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, op)
	return s.fail[op]
}

func (s *store) Take(ctx context.Context, svc string, m msg, lease time.Duration, now time.Time) (gobworker.Item[msg], error) {
	if err := s.record("take"); err != nil {
		return gobworker.Item[msg]{}, err
	}
	return s.Store.Take(ctx, svc, m, lease, now)
}

func (s *store) Get(ctx context.Context, partition, jobID string) (gobworker.Item[msg], error) {
	if err := s.record("get"); err != nil {
		return gobworker.Item[msg]{}, err
	}
	return s.Store.Get(ctx, partition, jobID)
}

func (s *store) Retake(ctx context.Context, seen gobworker.Item[msg], countFailure bool, maxErrors int, lease time.Duration, now time.Time) (gobworker.Item[msg], error) {
	if err := s.record("retake"); err != nil {
		return gobworker.Item[msg]{}, err
	}
	return s.Store.Retake(ctx, seen, countFailure, maxErrors, lease, now)
}

func (s *store) CancelExpired(ctx context.Context, c gobworker.Claim, now time.Time) error {
	if err := s.record("cancelExpired"); err != nil {
		return err
	}
	return s.Store.CancelExpired(ctx, c, now)
}

func (s *store) Release(ctx context.Context, c gobworker.Claim, now time.Time) error {
	if err := s.record("release"); err != nil {
		return err
	}
	return s.Store.Release(ctx, c, now)
}

func (s *store) Fail(ctx context.Context, c gobworker.Claim, reason string, permanent bool, maxErrors int, now time.Time) (gobworker.Item[msg], error) {
	if err := s.record("fail"); err != nil {
		return gobworker.Item[msg]{}, err
	}
	return s.Store.Fail(ctx, c, reason, permanent, maxErrors, now)
}

// item reads the item without recording a call.
func (s *store) item(m msg) gobworker.Item[msg] {
	it, _ := s.Store.Get(context.Background(), m.Tenant, m.ID)
	return it
}

// edit changes the item in place, as another worker or a cancel would.
func (s *store) edit(m msg, fn func(*gobworker.Item[msg])) {
	it := s.item(m)
	fn(&it)
	s.Put(it)
}

type protector struct {
	mu     sync.Mutex
	calls  []string
	refuse error
}

func (p *protector) Protect(_ context.Context, d time.Duration) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, "protect "+d.String())
	return p.refuse
}

func (p *protector) Unprotect(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, "unprotect")
	return nil
}

// Limits are those of ECS.
func (p *protector) Limits() gobworker.ProtectLimits {
	return gobworker.ProtectLimits{Min: time.Minute, Max: 48 * time.Hour}
}

func (p *protector) list() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

type fixture struct {
	t     *testing.T
	clock *clock
	queue *queue
	store *store
	reg   *gobworker.Registry[msg]
	deps  gobworker.Deps[msg]
	log   *bytes.Buffer
	// initial is the number of messages the fixture was given.
	initial int
}

func newFixture(t *testing.T, bodies ...string) *fixture {
	t.Helper()
	return newFixtureWith(t, gobworker.Options{}, nil, bodies...)
}

func newFixtureWith(t *testing.T, opts gobworker.Options, periods []gobworker.Period, bodies ...string) *fixture {
	t.Helper()
	clk := &clock{now: t0}
	f := &fixture{
		t:       t,
		clock:   clk,
		queue:   &queue{Queue: memqueue.New(memqueue.Options{Visibility: receiveVisibility, Clock: clk}), counts: map[string]int{}},
		store:   &store{Store: memstore.New[msg](itemCodec{}), fail: map[string]error{}},
		reg:     gobworker.NewRegistry[msg](periods...),
		log:     &bytes.Buffer{},
		initial: len(bodies),
	}
	for _, b := range bodies {
		if err := f.queue.Send(t.Context(), []byte(b), 0); err != nil {
			t.Fatal(err)
		}
	}
	f.deps = gobworker.Deps[msg]{
		Service: service,
		Options: opts,
		Config: gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{
			{Name: "jobs", Registries: []*gobworker.Registry[msg]{f.reg}},
		}},
		OpenQueue: func(context.Context, string) (gobworker.Queue, error) { return f.queue, nil },
		Store:     f.store,
		Codec:     codec{service: service},
		RunCodec:  runCodec{},
		IDs:       ids{},
		Clock:     clk,
		Logger:    slog.New(slog.NewTextHandler(io.MultiWriter(f.log, io.Discard), nil)),
		Rand:      func() float64 { return 0.5 },
	}
	return f
}

func (f *fixture) loop() *gobworker.Loop[msg] {
	f.t.Helper()
	l, err := gobworker.New(f.t.Context(), f.deps)
	if err != nil {
		f.t.Fatalf("New() error = %v", err)
	}
	return l
}

func (f *fixture) once(ctx context.Context, times int) {
	f.t.Helper()
	l := f.loop()
	for range times {
		if err := l.Once(ctx); err != nil {
			f.t.Fatalf("Once() error = %v", err)
		}
	}
}

// dispatcher sends every job to one queue, whatever its kind.
type dispatcher struct{ q gobworker.Sender }

func (d dispatcher) Dispatch(ctx context.Context, m msg) error {
	body, err := codec{service: service}.Encode(service, m)
	if err != nil {
		return err
	}
	return d.q.Send(ctx, body, 0)
}

// deleted lists the IDs of deleted messages.
func (f *fixture) deleted() []string {
	var ids []string
	for _, m := range f.queue.Messages() {
		if m.Deleted {
			ids = append(ids, m.ID)
		}
	}
	return ids
}

// visibility is how long from now until the message is visible again; receiveVisibility means
// the loop left it as received.
func (f *fixture) visibility(id string) time.Duration {
	for _, m := range f.queue.Messages() {
		if m.ID == id {
			return m.VisibleAt.Sub(f.clock.Now())
		}
	}
	f.t.Fatalf("no message %s", id)
	return 0
}

// requeued lists the delays of messages sent after the fixture's own, as requeues are.
func (f *fixture) requeued() []time.Duration {
	ds := []time.Duration{}
	for _, m := range f.queue.Messages()[f.initial:] {
		ds = append(ds, m.VisibleAt.Sub(m.SentAt))
	}
	return ds
}

func eventBody(t *testing.T, typ, value string) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"id": "evt-1", "type": typ, "tenant": "TENANT#t-1", "body": map[string]string{"name": value}})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func message() msg {
	return msg{ID: "job-1", Kind: "import", Tenant: "TENANT#t-1", Actor: "user-1", Payload: "plan-1"}
}

// jobBody gives the record an ID apart from the job ID, as an outbox does.
func jobBody(t *testing.T, m msg) string {
	t.Helper()
	b, err := encode(service, "record-"+m.ID, m)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// complete finishes the job's work and makes the item terminal.
func complete(ctx context.Context, task *gobworker.Task[msg]) error {
	if _, err := task.Checkpoint(ctx, gobworker.Progress{Total: 3, Succeeded: 3}); err != nil {
		return err
	}
	if err := task.Finalize(ctx); err != nil {
		return err
	}
	return task.Finish(ctx, "result-1")
}

// itemName reads the event's name, failing as unreadable without one.
func itemName(value any) (event, string, error) {
	e, _ := value.(event)
	s, ok := e.Body["name"]
	if !ok {
		return e, "", gobworker.ErrUnreadable
	}
	return e, s, nil
}
