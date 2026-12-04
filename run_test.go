package gobworker_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker"
	"github.com/sasaron/gobworker/memqueue"
)

// lanes is a loop of three queues: imports with the given concurrency and import jobs, reports and
// events with concurrency 1 and one event-only registry shared between them.
type lanes struct {
	f       *fixture
	queues  map[string]*memqueue.Queue
	release chan struct{}

	mu      sync.Mutex
	started []string
	events  []string
}

func newLanes(t *testing.T, concurrency int) *lanes {
	t.Helper()
	ls := &lanes{f: newFixture(t), queues: map[string]*memqueue.Queue{}, release: make(chan struct{})}
	for _, name := range []string{"imports", "reports", "events"} {
		ls.queues[name] = memqueue.New(memqueue.Options{})
	}
	events := gobworker.NewRegistry[msg]()
	ls.f.deps.Config = gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{
		{Name: "imports", Concurrency: concurrency, Registries: []*gobworker.Registry[msg]{ls.f.reg}},
		{Name: "reports", Registries: []*gobworker.Registry[msg]{events}},
		{Name: "events", Registries: []*gobworker.Registry[msg]{events}},
	}}
	ls.f.deps.OpenQueue = func(_ context.Context, name string) (gobworker.Queue, error) { return ls.queues[name], nil }
	// A job holds its slot until release, then steps once, so it sees the stop signal there.
	if err := ls.f.reg.AddJob("import", gobworker.Spec[msg]{Handler: func(ctx context.Context, task *gobworker.Task[msg]) error {
		ls.mu.Lock()
		ls.started = append(ls.started, task.Message.ID)
		ls.mu.Unlock()
		<-ls.release
		if _, err := task.Step(ctx, func(context.Context) (gobworker.Progress, error) { return gobworker.Progress{}, nil }); err != nil {
			return err
		}
		if err := task.Finalize(ctx); err != nil {
			return err
		}
		return task.Finish(ctx, "")
	}}); err != nil {
		t.Fatal(err)
	}
	if err := events.Subscribe("item.created", func(_ context.Context, v any) (gobworker.Result, error) {
		_, name, err := itemName(v)
		ls.mu.Lock()
		ls.events = append(ls.events, name)
		ls.mu.Unlock()
		return gobworker.Result{}, err
	}); err != nil {
		t.Fatal(err)
	}
	return ls
}

func (ls *lanes) send(t *testing.T, queue, body string) {
	t.Helper()
	if err := ls.queues[queue].Send(t.Context(), []byte(body), 0); err != nil {
		t.Fatal(err)
	}
}

func (ls *lanes) sendJobs(t *testing.T, ids ...string) {
	t.Helper()
	for _, id := range ids {
		m := message()
		m.ID = id
		ls.send(t, "imports", jobBody(t, m))
	}
}

// run starts Run and returns a stop that cancels it, lets the jobs go once the loop has passed the
// stop signal on, and waits for Run to return.
func (ls *lanes) run(t *testing.T) (stop func()) {
	t.Helper()
	l := ls.f.loop()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	return func() {
		cancel()
		synctest.Wait()
		close(ls.release)
		if err := <-done; err != nil {
			t.Errorf("Run() error = %v, want nil", err)
		}
	}
}

func (ls *lanes) snapshot() (started, events []string) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	return slices.Clone(ls.started), slices.Clone(ls.events)
}

// A queue never has more messages in handling than its concurrency: the third job waits unreceived.
func TestRun_FullQueue_HoldsItsConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ls := newLanes(t, 2)
		ls.sendJobs(t, "job-1", "job-2", "job-3")
		stop := ls.run(t)
		synctest.Wait()

		started, _ := ls.snapshot()
		slices.Sort(started)
		if want := []string{"job-1", "job-2"}; !slices.Equal(started, want) {
			t.Errorf("started = %v, want %v", started, want)
		}
		if got := ls.queues["imports"].Messages()[2].ReceiveCount; got != 0 {
			t.Errorf("receive count of the third job = %d, want 0", got)
		}
		stop()
	})
}

// A queue whose slots hold long jobs does not keep the other queues from receiving.
func TestRun_FullQueue_OthersStillReceive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ls := newLanes(t, 1)
		ls.sendJobs(t, "job-1", "job-2")
		ls.send(t, "reports", eventBody(t, "item.created", "report"))
		ls.send(t, "events", eventBody(t, "item.created", "event"))
		stop := ls.run(t)
		synctest.Wait()

		started, events := ls.snapshot()
		if want := []string{"job-1"}; !slices.Equal(started, want) {
			t.Errorf("started = %v, want %v", started, want)
		}
		slices.Sort(events)
		if want := []string{"event", "report"}; !slices.Equal(events, want) {
			t.Errorf("events handled = %v, want %v", events, want)
		}
		stop()
	})
}

// Stopping Run releases every running job at its next step, and Run returns once they have.
func TestRun_Stop_ReleasesRunningJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ls := newLanes(t, 2)
		ls.sendJobs(t, "job-1", "job-2")
		stop := ls.run(t)
		synctest.Wait()
		stop()

		for _, id := range []string{"job-1", "job-2"} {
			m := message()
			m.ID = id
			it := ls.f.store.item(m)
			if it.Status != gobworker.StatusRunning || it.ReleasedAttempt != 1 {
				t.Errorf("%s: status %s, released attempt %d, want running and 1", id, it.Status, it.ReleasedAttempt)
			}
		}
	})
}

// runUntilIdle runs l until every worker waits, then stops it and checks that Run returns nil.
func runUntilIdle(t *testing.T, l *gobworker.Loop[msg]) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	synctest.Wait()
	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run() error = %v, want nil", err)
	}
}

// Each message is deleted, requeued and routed on the queue it came from, by that queue's registries.
func TestRun_OwnRegistries_HandleOnTheirQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		qs := map[string]*memqueue.Queue{}
		regs := map[string]*gobworker.Registry[msg]{}
		for _, n := range []string{"imports", "reports", "events"} {
			qs[n] = memqueue.New(memqueue.Options{})
			regs[n] = gobworker.NewRegistry[msg]()
		}
		f.deps.Config = gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{
			{Name: "imports", Registries: []*gobworker.Registry[msg]{regs["imports"]}},
			{Name: "reports", Registries: []*gobworker.Registry[msg]{regs["reports"]}},
			{Name: "events", Registries: []*gobworker.Registry[msg]{regs["events"]}},
		}}
		f.deps.OpenQueue = func(_ context.Context, name string) (gobworker.Queue, error) { return qs[name], nil }
		if err := regs["reports"].AddJob("report", gobworker.Spec[msg]{Handler: complete}); err != nil {
			t.Fatal(err)
		}
		if err := regs["events"].Subscribe("item.created", func(context.Context, any) (gobworker.Result, error) {
			return gobworker.Result{RequeueAfter: time.Minute}, nil
		}); err != nil {
			t.Fatal(err)
		}
		m := message()
		m.Kind = "report"
		if err := qs["reports"].Send(t.Context(), []byte(jobBody(t, m)), 0); err != nil {
			t.Fatal(err)
		}
		if err := qs["events"].Send(t.Context(), []byte(eventBody(t, "item.created", "e")), 0); err != nil {
			t.Fatal(err)
		}
		runUntilIdle(t, f.loop())

		if got := len(qs["imports"].Messages()); got != 0 {
			t.Errorf("imports has %d messages, want 0", got)
		}
		if rm := qs["reports"].Messages(); len(rm) != 1 || !rm[0].Deleted {
			t.Errorf("reports messages = %+v, want the job deleted", rm)
		}
		if em := qs["events"].Messages(); len(em) != 2 || !em[0].Deleted || em[1].Deleted {
			t.Errorf("events messages = %+v, want the event requeued on its queue", em)
		}
		if got := f.store.item(m).Status; got != gobworker.StatusSucceeded {
			t.Errorf("status = %s, want %s", got, gobworker.StatusSucceeded)
		}
	})
}

// panicky panics in Decode on one body, as a broken codec would.
type panicky struct{ gobworker.Codec[msg] }

func (p panicky) Decode(body []byte) (gobworker.Envelope[msg], error) {
	if string(body) == "panic" {
		panic("broken codec")
	}
	return p.Codec.Decode(body)
}

// A panic outside a handler is logged and the worker goes on; the message is left to redelivery.
func TestRun_CodecPanics_WorkerGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, "panic", eventBody(t, "item.created", "a"))
		f.deps.Codec = panicky{f.deps.Codec}
		var got []string
		if err := f.reg.Subscribe("item.created", func(_ context.Context, v any) (gobworker.Result, error) {
			_, name, err := itemName(v)
			got = append(got, name)
			return gobworker.Result{}, err
		}); err != nil {
			t.Fatal(err)
		}
		runUntilIdle(t, f.loop())

		if !slices.Equal(got, []string{"a"}) {
			t.Errorf("handled %v, want [a]", got)
		}
		if got := f.deleted(); !slices.Equal(got, []string{"m-1"}) {
			t.Errorf("deleted = %v, want [m-1]", got)
		}
		if log := f.log.String(); !strings.Contains(log, `msg="worker panicked" queue=jobs cause_type=string`) {
			t.Errorf("log = %s, want the panic logged with its queue", log)
		}
	})
}

// failing is a queue whose Receive always fails, and counts the calls.
type failing struct {
	*memqueue.Queue
	mu    sync.Mutex
	calls int
}

func (q *failing) Receive(context.Context, time.Duration) (gobworker.Received, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls++
	return gobworker.Received{}, false, errors.New("receive failed")
}

// Each worker of a failing queue waits ReceiveRetry after an error, while other queues are handled.
func TestRun_ReceiveFails_EachWorkerWaitsOthersGoOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, eventBody(t, "item.created", "a"))
		bad := &failing{Queue: memqueue.New(memqueue.Options{})}
		f.deps.Config.Queues = append(f.deps.Config.Queues, gobworker.QueueConfig[msg]{Name: "bad", Concurrency: 2, Registries: []*gobworker.Registry[msg]{f.reg}})
		f.deps.OpenQueue = func(_ context.Context, name string) (gobworker.Queue, error) {
			if name == "bad" {
				return bad, nil
			}
			return f.queue, nil
		}
		var handled int
		if err := f.reg.Subscribe("item.created", func(context.Context, any) (gobworker.Result, error) {
			handled++
			return gobworker.Result{}, nil
		}); err != nil {
			t.Fatal(err)
		}
		runUntilIdle(t, f.loop())

		if handled != 1 {
			t.Errorf("handled %d events on the healthy queue, want 1", handled)
		}
		if bad.calls != 2 {
			t.Errorf("receives on the failing queue = %d, want 2, one per worker before its retry wait", bad.calls)
		}
		if log := f.log.String(); !strings.Contains(log, `msg="can't receive from the queue" queue=bad error="receive failed"`) {
			t.Errorf("log = %s, want the receive error logged with its queue", log)
		}
	})
}

// Two overlapping jobs, the second started later: protection is extended to cover the second, held
// when the first ends, and removed once when the second ends.
func TestRun_OverlappingJobs_ProtectedUntilLastEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.deps.Config.Queues[0].Concurrency = 2
		p := &protector{}
		f.deps.Protector = p
		ends := map[string]chan struct{}{"job-1": make(chan struct{}), "job-2": make(chan struct{})}
		if err := f.reg.AddJob("import", gobworker.Spec[msg]{Protect: time.Hour, Timeout: time.Hour, Handler: func(ctx context.Context, task *gobworker.Task[msg]) error {
			<-ends[task.Message.ID]
			return complete(ctx, task)
		}}); err != nil {
			t.Fatal(err)
		}
		send := func(id string) {
			m := message()
			m.ID = id
			if err := f.queue.Send(t.Context(), []byte(jobBody(t, m)), 0); err != nil {
				t.Fatal(err)
			}
		}
		l := f.loop()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- l.Run(ctx) }()

		send("job-1")
		synctest.Wait()
		f.clock.set(t0.Add(time.Minute))
		send("job-2")
		synctest.Wait()
		if got, want := p.list(), []string{"protect 1h0m0s", "protect 1h0m0s"}; !slices.Equal(got, want) {
			t.Errorf("after both started: protector calls = %v, want %v", got, want)
		}

		close(ends["job-1"])
		synctest.Wait()
		if got, want := p.list(), []string{"protect 1h0m0s", "protect 1h0m0s"}; !slices.Equal(got, want) {
			t.Errorf("after the first ended: protector calls = %v, want %v", got, want)
		}

		close(ends["job-2"])
		synctest.Wait()
		if got, want := p.list(), []string{"protect 1h0m0s", "protect 1h0m0s", "unprotect"}; !slices.Equal(got, want) {
			t.Errorf("after the last ended: protector calls = %v, want %v", got, want)
		}
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run() error = %v, want nil", err)
		}
	})
}

// A job whose deadline falls within the protection already set does not call the protector again.
func TestRun_JobWithinProtection_NoSecondProtect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.deps.Config.Queues[0].Concurrency = 2
		p := &protector{}
		f.deps.Protector = p
		end := make(chan struct{})
		for kind, d := range map[string]time.Duration{"long": 2 * time.Hour, "short": time.Hour} {
			if err := f.reg.AddJob(kind, gobworker.Spec[msg]{Protect: d, Timeout: d, Handler: func(ctx context.Context, task *gobworker.Task[msg]) error {
				<-end
				return complete(ctx, task)
			}}); err != nil {
				t.Fatal(err)
			}
		}
		send := func(kind string) {
			m := message()
			m.ID, m.Kind = "job-"+kind, kind
			if err := f.queue.Send(t.Context(), []byte(jobBody(t, m)), 0); err != nil {
				t.Fatal(err)
			}
		}
		l := f.loop()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- l.Run(ctx) }()

		send("long")
		synctest.Wait()
		send("short")
		synctest.Wait()
		if got, want := p.list(), []string{"protect 2h0m0s"}; !slices.Equal(got, want) {
			t.Errorf("protector calls = %v, want %v", got, want)
		}
		close(end)
		synctest.Wait()
		if got, want := p.list(), []string{"protect 2h0m0s", "unprotect"}; !slices.Equal(got, want) {
			t.Errorf("protector calls = %v, want %v", got, want)
		}
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run() error = %v, want nil", err)
		}
	})
}
