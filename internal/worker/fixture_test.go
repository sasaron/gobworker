package worker_test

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

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/memqueue"
	"github.com/sasaron/gobworker/internal/memstore"
	"github.com/sasaron/gobworker/internal/registry"
	"github.com/sasaron/gobworker/internal/worker"
)

//declscope:shared
const service = "reports"

//declscope:shared
var t0 = time.Date(2026, 9, 27, 10, 0, 0, 0, time.UTC)

// limits are those of an SQS queue with a redrive policy.
var limits = job.QueueLimits{
	MaxDelay: memqueue.DefaultMaxDelay, MaxVisibility: memqueue.DefaultMaxVisibility, MaxReceiveWait: memqueue.DefaultMaxReceiveWait, MaxReceives: 5, System: "aws.sqs",
}

// receiveVisibility is the queue's visibility on receive, apart from every value the loop sets.
//
//declscope:shared
const receiveVisibility = 17 * time.Second

//declscope:shared
var errBoom = errors.New("boom")

//declscope:shared
type clock struct {
	//declscope:private
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

//declscope:shared
func (c *clock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// queue wraps memqueue to fake receive counts.
type queue struct {
	*memqueue.Queue
	mu sync.Mutex
	//declscope:shared
	counts map[string]int
}

func (q *queue) Receive(ctx context.Context, wait time.Duration) (job.Received, bool, error) {
	r, ok, err := q.Queue.Receive(ctx, wait)
	q.mu.Lock()
	defer q.mu.Unlock()
	if n, set := q.counts[r.ID]; ok && set {
		r.ReceiveCount = n
	}
	return r, ok, err
}

// store wraps memstore to fail chosen operations and record calls.
//
//declscope:shared
type store struct {
	*memstore.Store[msg]
	//declscope:private
	mu    sync.Mutex
	calls []string
	fail  map[string]error
	//declscope:private
	gets int
	//declscope:private
	await map[int]chan struct{}
}

func (s *store) record(op string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, op)
	if op == "get" {
		s.gets++
		if ch, ok := s.await[s.gets]; ok {
			close(ch)
		}
	}
	return s.fail[op]
}

// awaitGets blocks until the item is read n more times; a heartbeat reads it once.
//
//declscope:shared
func (s *store) awaitGets(n int) {
	s.mu.Lock()
	ch := make(chan struct{})
	if s.await == nil {
		s.await = map[int]chan struct{}{}
	}
	s.await[s.gets+n] = ch
	s.mu.Unlock()
	<-ch
}

func (s *store) Take(ctx context.Context, svc string, m msg, lease time.Duration, now time.Time) (job.Item[msg], error) {
	if err := s.record("take"); err != nil {
		return job.Item[msg]{}, err
	}
	return s.Store.Take(ctx, svc, m, lease, now)
}

func (s *store) Get(ctx context.Context, partition, jobID string) (job.Item[msg], error) {
	if err := s.record("get"); err != nil {
		return job.Item[msg]{}, err
	}
	return s.Store.Get(ctx, partition, jobID)
}

func (s *store) Retake(ctx context.Context, seen job.Item[msg], countFailure bool, maxErrors int, lease time.Duration, now time.Time) (job.Item[msg], error) {
	if err := s.record("retake"); err != nil {
		return job.Item[msg]{}, err
	}
	return s.Store.Retake(ctx, seen, countFailure, maxErrors, lease, now)
}

func (s *store) CancelExpired(ctx context.Context, c job.Claim, now time.Time) error {
	if err := s.record("cancelExpired"); err != nil {
		return err
	}
	return s.Store.CancelExpired(ctx, c, now)
}

func (s *store) Release(ctx context.Context, c job.Claim, now time.Time) error {
	if err := s.record("release"); err != nil {
		return err
	}
	return s.Store.Release(ctx, c, now)
}

func (s *store) Fail(ctx context.Context, c job.Claim, reason string, permanent bool, maxErrors int, now time.Time) (job.Item[msg], error) {
	if err := s.record("fail"); err != nil {
		return job.Item[msg]{}, err
	}
	return s.Store.Fail(ctx, c, reason, permanent, maxErrors, now)
}

// item reads the item without recording a call.
//
//declscope:shared
func (s *store) item(m msg) job.Item[msg] {
	it, _ := s.Store.Get(context.Background(), m.Tenant, m.ID)
	return it
}

// edit changes the item in place, as another worker or a cancel would.
//
//declscope:shared
func (s *store) edit(m msg, fn func(*job.Item[msg])) {
	it := s.item(m)
	fn(&it)
	s.Put(it)
}

//declscope:shared
type protector struct {
	//declscope:private
	mu sync.Mutex
	//declscope:private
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
func (p *protector) Limits() (minimum, maximum time.Duration) {
	return time.Minute, 48 * time.Hour
}

//declscope:shared
func (p *protector) list() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

//declscope:shared
type fixture struct {
	//declscope:private
	t     *testing.T
	clock *clock
	queue *queue
	store *store
	reg   *registry.Registry[msg]
	deps  worker.Deps[msg]
	log   *bytes.Buffer
	// initial is the number of messages the fixture was given.
	initial int
}

//declscope:shared
func newFixture(t *testing.T, bodies ...string) *fixture {
	t.Helper()
	return newFixtureWith(t, job.Options{}, nil, bodies...)
}

//declscope:shared
func newFixtureWith(t *testing.T, opts job.Options, periods []job.Period, bodies ...string) *fixture {
	t.Helper()
	clk := &clock{now: t0}
	f := &fixture{
		t:       t,
		clock:   clk,
		queue:   &queue{Queue: memqueue.New(memqueue.Options{Visibility: receiveVisibility, Limits: limits, Now: clk.Now}), counts: map[string]int{}},
		store:   &store{Store: memstore.New[msg](itemCodec{}), fail: map[string]error{}},
		reg:     registry.New[msg](periods...),
		log:     &bytes.Buffer{},
		initial: len(bodies),
	}
	for _, b := range bodies {
		if err := f.queue.Send(t.Context(), []byte(b), 0); err != nil {
			t.Fatal(err)
		}
	}
	f.deps = worker.Deps[msg]{
		Service: service,
		Options: opts,
		Queues: []registry.QueueConfig[msg]{
			{Name: "jobs", Registries: []*registry.Registry[msg]{f.reg}},
		},
		OpenQueue: func(context.Context, string) (job.Queue, error) { return f.queue, nil },
		Store:     f.store,
		Codec:     codec{service: service},
		RunCodec:  runCodec{},
		Now:       clk.Now,
		Logger:    slog.New(slog.NewTextHandler(io.MultiWriter(f.log, io.Discard), nil)),
		Rand:      func() float64 { return 0.5 },
	}
	return f
}

//declscope:shared
func (f *fixture) loop() *worker.Loop[msg] {
	f.t.Helper()
	l, err := worker.New(f.deps)
	if err != nil {
		f.t.Fatalf("New() error = %v", err)
	}
	return l
}

//declscope:shared
func (f *fixture) once(ctx context.Context, times int) {
	f.t.Helper()
	l := f.loop()
	for range times {
		if err := l.Once(ctx); err != nil {
			f.t.Fatalf("Once() error = %v", err)
		}
	}
}

// deleted lists the IDs of deleted messages.
//
//declscope:shared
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
//
//declscope:shared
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
//
//declscope:shared
func (f *fixture) requeued() []time.Duration {
	ds := []time.Duration{}
	for _, m := range f.queue.Messages()[f.initial:] {
		ds = append(ds, m.VisibleAt.Sub(m.SentAt))
	}
	return ds
}

//declscope:shared
func eventBody(t *testing.T, typ, value string) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"id": "evt-1", "type": typ, "tenant": "TENANT#t-1", "body": map[string]string{"name": value}})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

//declscope:shared
func message() msg {
	return msg{ID: "job-1", Kind: "import", Tenant: "TENANT#t-1", Actor: "user-1", Payload: "plan-1"}
}

// jobBody gives the record an ID apart from the job ID, as an outbox does.
//
//declscope:shared
func jobBody(t *testing.T, m msg) string {
	t.Helper()
	b, err := encode(service, "record-"+m.ID, m)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// complete finishes the job's work and makes the item terminal.
//
//declscope:shared
func complete(ctx context.Context, task *job.Task[msg]) error {
	if _, err := task.Checkpoint(ctx, job.Progress{Total: 3, Succeeded: 3}); err != nil {
		return err
	}
	if err := task.Finalize(ctx); err != nil {
		return err
	}
	return task.Finish(ctx, "result-1")
}

// itemName reads the event's name, failing as unreadable without one.
//
//declscope:shared
func itemName(value any) (event, string, error) {
	e, _ := value.(event)
	s, ok := e.Body["name"]
	if !ok {
		return e, "", job.ErrUnreadable
	}
	return e, s, nil
}

// build runs New and then the checks that Run and Once make against the drivers.
//
//declscope:shared
func build(ctx context.Context, d worker.Deps[msg]) (*worker.Loop[msg], error) {
	l, err := worker.New(d)
	if err != nil {
		return nil, err
	}
	if err := worker.Start(ctx, l); err != nil {
		return nil, err
	}
	return l, nil
}
