package gobworker_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/sasaron/gobworker"
	"github.com/sasaron/gobworker/memqueue"
)

// lanes is a loop of three queues: imports with the given concurrency and import jobs, reports and
// events with concurrency 1 and an event subscriber each.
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
	reg := []*gobworker.Registry[msg]{ls.f.reg}
	ls.f.deps.Config = gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{
		{Name: "imports", Concurrency: concurrency, Registries: reg},
		{Name: "reports", Registries: reg},
		{Name: "events", Registries: reg},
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
	if err := ls.f.reg.Subscribe("item.created", func(_ context.Context, v any) (gobworker.Result, error) {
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
