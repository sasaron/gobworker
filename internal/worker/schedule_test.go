package worker_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/memqueue"
	"github.com/sasaron/gobworker/internal/memstore"
	"github.com/sasaron/gobworker/internal/registry"
	"github.com/sasaron/gobworker/internal/worker"
)

// The schedule tests run in a fixed offset other than UTC, with a layout that has no "Z".
var (
	zone   = time.FixedZone("UTC+9", 9*60*60)
	layout = "2006-01-02T15:04:05-07:00"
	//declscope:shared
	schedOpts = job.Options{Location: zone, TimeLayout: layout}
	//declscope:shared
	hourly = job.Period{Name: "hourly", Every: time.Hour}
	//declscope:shared
	daily = job.Period{Name: "daily", Every: 24 * time.Hour}
)

func format(t time.Time) string { return t.In(zone).Format(layout) }

type triggerFixture struct {
	store *memstore.Store[msg]
	queue *memqueue.Queue
	deps  worker.Deps[msg]
}

// newTrigger builds a loop the way a scheduler process does: a registry with periods and no handlers.
func newTrigger(now time.Time, periods ...job.Period) *triggerFixture {
	clk := &clock{now: now}
	tf := &triggerFixture{store: memstore.New[msg](itemCodec{}), queue: memqueue.New(memqueue.Options{Now: clk.Now})}
	reg := registry.New[msg](periods...)
	tf.deps = worker.Deps[msg]{
		Service:   service,
		Options:   schedOpts,
		Queues:    []registry.QueueConfig[msg]{{Name: "jobs", Registries: []*registry.Registry[msg]{reg}}},
		OpenQueue: func(context.Context, string) (job.Queue, error) { return tf.queue, nil },
		Store:     tf.store,
		Codec:     codec{service: service},
		RunCodec:  runCodec{},
		Now:       clk.Now,
		Logger:    slog.New(slog.DiscardHandler),
	}
	return tf
}

func (tf *triggerFixture) run(t *testing.T, args ...string) error {
	t.Helper()
	l, err := worker.New(tf.deps)
	if err != nil {
		t.Fatal(err)
	}
	return l.Trigger(t.Context(), append([]string{"schedule"}, args...))
}

// put writes an item for the run of name at at with attempt.
func (tf *triggerFixture) put(t *testing.T, name string, at time.Time, attempt int, st job.Status) {
	t.Helper()
	m, err := runCodec{}.Trigger(service, "schedule:"+name, name, at, attempt, format(at))
	if err != nil {
		t.Fatal(err)
	}
	tf.store.Put(job.Item[msg]{Message: m, Status: st, Attempt: 1})
}

func (tf *triggerFixture) sent(t *testing.T) []msg {
	t.Helper()
	var ms []msg
	for _, qm := range tf.queue.Messages() {
		env, err := codec{service: service}.Decode(qm.Body)
		if err != nil {
			t.Fatal(err)
		}
		ms = append(ms, env.Job)
	}
	return ms
}

// With a scheduled time, a run with no item or an unfinished item is sent; a finished run and one
// that hasn't come are refused.
func TestTrigger_ScheduledTime_SendsOnlyUnfinishedPastRuns(t *testing.T) {
	now := t0.Add(42 * time.Minute)
	prev := t0.Add(-time.Hour)
	tf := newTrigger(now, hourly)

	if err := tf.run(t, "hourly", format(prev)); err != nil {
		t.Fatalf("run with no item: %v", err)
	}
	tf.put(t, "hourly", prev, 0, job.StatusRunning)
	if err := tf.run(t, "hourly", format(prev)); err != nil {
		t.Fatalf("unfinished run: %v", err)
	}
	for _, st := range []job.Status{job.StatusSucceeded, job.StatusFailed} {
		tf.put(t, "hourly", prev, 0, st)
		if err := tf.run(t, "hourly", format(prev)); !errors.Is(err, job.ErrFinished) {
			t.Errorf("run finished as %s: error = %v, want ErrFinished", st, err)
		}
	}
	for _, args := range [][]string{
		{"hourly", format(t0.Add(time.Hour))},   // hasn't come
		{"hourly", "2026-06-01T00:00:00+09:00"}, // older than the retention
		{"weekly"},                              // not in the list
		{},
	} {
		if err := tf.run(t, args...); err == nil {
			t.Errorf("args %q passed", args)
		}
	}
	sent := tf.sent(t)
	if len(sent) != 2 {
		t.Fatalf("sent %d messages, want 2", len(sent))
	}
	want := msg{ID: triggerID(service, "hourly", prev, 0), Kind: "schedule:hourly", Tenant: "GLOBAL", Actor: "hourly", Payload: "2026-09-27T18:00:00+09:00"}
	if sent[0] != want {
		t.Errorf("sent %+v, want %+v", sent[0], want)
	}
}

// Without a time, the run of the period containing now is sent.
func TestTrigger_NoTime_SendsCurrentPeriod(t *testing.T) {
	tf := newTrigger(t0.Add(42*time.Minute), hourly)
	if err := tf.run(t, "hourly"); err != nil {
		t.Fatal(err)
	}
	if sent := tf.sent(t); len(sent) != 1 || sent[0].Payload != format(t0) {
		t.Errorf("sent %+v, want the run at %s", sent, format(t0))
	}
}

// Trigger needs a RunCodec to build the trigger job, and sends nothing without one.
func TestTrigger_NoRunCodec_Rejected(t *testing.T) {
	tf := newTrigger(t0.Add(42*time.Minute), hourly)
	tf.deps.RunCodec = nil
	err := tf.run(t, "hourly")
	if err == nil || err.Error() != "gobworker: missing trigger dependencies" {
		t.Errorf("Trigger() error = %v, want gobworker: missing trigger dependencies", err)
	}
	if n := len(tf.queue.Messages()); n != 0 {
		t.Errorf("sent %d, want 0", n)
	}
}

// A numbered attempt sends a daily run whose previous attempt failed, within the retry window, with
// a job ID by attempt. The same attempt again is sent with the same job ID for the loop to drop.
func TestTrigger_Attempt_RetriesFailedDailyRun(t *testing.T) {
	now := t0.Add(42 * time.Minute)
	day := job.FloorTime(schedOpts, daily, now)
	at := format(day)
	tf := newTrigger(now, hourly, daily)

	if err := tf.run(t, "daily", at, "--attempt", "1"); err == nil {
		t.Error("attempt 1 passed without attempt 0")
	}
	tf.put(t, "daily", day, 0, job.StatusRunning)
	if err := tf.run(t, "daily", at, "--attempt", "1"); err == nil {
		t.Error("attempt 1 passed while attempt 0 runs")
	}
	tf.put(t, "daily", day, 0, job.StatusFailed)
	for range 2 {
		if err := tf.run(t, "daily", at, "--attempt", "1"); err != nil {
			t.Fatalf("attempt 1 after a failed attempt 0: %v", err)
		}
	}
	if err := tf.run(t, "daily", at, "--attempt", "2"); err == nil {
		t.Error("attempt 2 passed without attempt 1")
	}
	tf.put(t, "daily", day, 1, job.StatusSucceeded)
	if err := tf.run(t, "daily", at, "--attempt", "1"); !errors.Is(err, job.ErrFinished) {
		t.Errorf("finished attempt 1: error = %v, want ErrFinished", err)
	}
	if err := tf.run(t, "daily", at, "--attempt", "2"); err == nil {
		t.Error("attempt 2 passed after a succeeded attempt 1")
	}

	sent := tf.sent(t)
	if len(sent) != 2 {
		t.Fatalf("sent %d messages, want 2", len(sent))
	}
	want := triggerID(service, "daily", day, 1)
	for _, m := range sent {
		got, err := job.ParseTime(schedOpts, daily, m.Payload)
		if m.ID != want || err != nil || !got.Equal(day) {
			t.Errorf("sent %s at %v, %v, want %s at %v", m.ID, got, err, want, day)
		}
	}
}

// scheduledFuncFixture is a loop whose registry lists hourly.
func scheduledFuncFixture(t *testing.T, lease time.Duration, fn func(ctx context.Context, at time.Time) error) *fixture {
	t.Helper()
	f := newFixtureWith(t, schedOpts, []job.Period{hourly})
	if err := f.reg.AddScheduledFunc("hourly", lease, fn); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fixture) trigger(t *testing.T, now time.Time) {
	t.Helper()
	d := f.deps
	d.Now = func() time.Time { return now }
	l, err := worker.New(d)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
		t.Fatal(err)
	}
	// The trigger message is one of the fixture's own, not a requeue.
	f.initial++
}

// The loop runs the task at the scheduled time of the trigger job and finishes the item. A second
// copy for the same time finds the item terminal and is dropped.
func TestLoop_ScheduledFunc_RunsOnce(t *testing.T) {
	var got []time.Time
	var visibility time.Duration
	var f *fixture
	f = scheduledFuncFixture(t, 10*time.Minute, func(_ context.Context, at time.Time) error {
		got = append(got, at)
		visibility = f.visibility("m-0")
		return nil
	})
	f.trigger(t, t0.Add(time.Minute))
	f.trigger(t, t0.Add(time.Minute))

	f.once(t.Context(), 2)
	if !slices.EqualFunc(got, []time.Time{t0}, time.Time.Equal) {
		t.Errorf("handler called at %v", got)
	}
	if visibility != 10*time.Minute {
		t.Errorf("visibility while running = %v, want the task's lease 10m", visibility)
	}
	it, err := f.store.Store.Get(t.Context(), "GLOBAL", triggerID(service, "hourly", t0, 0))
	if err != nil || it.Status != job.StatusSucceeded {
		t.Errorf("item = %+v, %v", it, err)
	}
	if got := f.deleted(); len(got) != 2 {
		t.Errorf("deleted = %v", got)
	}
}

// A long scheduled task registered with AddScheduledJobs sends, when its trigger job runs, one job per
// unit under an ID derived from the schedule, the scheduled time and the unit key.
func TestLoop_ScheduledJobs_SendsUnits(t *testing.T) {
	var listedAt time.Time
	f := newFixtureWith(t, schedOpts, []job.Period{hourly})
	if err := f.reg.AddScheduledJobs("hourly", "import", func(_ context.Context, at time.Time) ([]registry.Unit[msg], error) {
		listedAt = at
		return []registry.Unit[msg]{
			{Key: "t-1", Message: msg{Tenant: "TENANT#t-1", Payload: "p"}},
			{Key: "t-2", Message: msg{Tenant: "TENANT#t-2"}},
		}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.reg.AddJob("import", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	f.trigger(t, t0.Add(time.Minute))

	f.once(t.Context(), 1)
	var got []msg
	for _, qm := range f.queue.Messages() {
		env, err := codec{service: service}.Decode(qm.Body)
		if err != nil {
			t.Fatalf("Decode() error = %v", err)
		}
		if env.Job.Kind == "import" {
			got = append(got, env.Job)
		}
	}
	want := []msg{
		{ID: scheduledID(service, "import", "hourly", t0, "t-1"), Kind: "import", Tenant: "TENANT#t-1", Actor: "hourly", Payload: "p"},
		{ID: scheduledID(service, "import", "hourly", t0, "t-2"), Kind: "import", Tenant: "TENANT#t-2", Actor: "hourly"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("sent %+v, want %+v", got, want)
	}
	if !listedAt.Equal(t0) {
		t.Errorf("units listed at %v, want %v", listedAt, t0)
	}
}

// HandleEvent passes the body to its subscriber and returns failures, waits, missing subscribers,
// unreadable bodies and non-events as errors.
func TestRegistry_HandleEvent_ErrorsOnAnythingButSuccess(t *testing.T) {
	reg := registry.New[msg]()
	var seen []string
	if err := reg.Subscribe("item.canceled", func(_ context.Context, v any) (time.Duration, error) {
		_, s, _ := itemName(v)
		seen = append(seen, s)
		switch s {
		case "fail":
			return 0, errBoom
		case "wait":
			return time.Minute, nil
		}
		return 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	c := codec{service: service}
	if err := reg.HandleEvent(t.Context(), c, []byte(eventBody(t, "item.canceled", "ok"))); err != nil {
		t.Errorf("HandleEvent() error = %v", err)
	}
	for _, body := range []string{
		eventBody(t, "item.canceled", "fail"),
		eventBody(t, "item.canceled", "wait"),
		eventBody(t, "item.unknown", "ok"),
		"{",
		jobBody(t, message()),
	} {
		if err := reg.HandleEvent(t.Context(), c, []byte(body)); err == nil {
			t.Errorf("HandleEvent(%s) error = nil", body)
		}
	}
	if want := []string{"ok", "fail", "wait"}; !slices.Equal(seen, want) {
		t.Errorf("subscriber got %v, want %v", seen, want)
	}
}

func TestRegistry_HandleEventOfAnInvalidBody_ReturnsErrInvalid(t *testing.T) {
	err := registry.New[msg]().HandleEvent(t.Context(), codec{service: service}, []byte(mismatched(t)))
	want := `gobworker: invalid event: gobworker: invalid message: sender "TENANT#t-2" differs from job tenant "TENANT#t-1"`
	if !errors.Is(err, job.ErrInvalid) || err.Error() != want {
		t.Errorf("HandleEvent() error = %v, want %s", err, want)
	}
}

func TestRegistry_HandleEventOfAnUnreadableBody_ReturnsErrUnreadable(t *testing.T) {
	err := registry.New[msg]().HandleEvent(t.Context(), codec{service: service}, []byte("{"))
	if !errors.Is(err, job.ErrUnreadable) || errors.Is(err, job.ErrInvalid) {
		t.Errorf("HandleEvent() error = %v, want ErrUnreadable and not ErrInvalid", err)
	}
}

func TestRegistry_Subscribed_ReportsExactAndPrefixSubscriptions(t *testing.T) {
	reg := registry.New[msg]()
	_ = reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { return 0, nil })
	_ = reg.SubscribePrefix("order.", func(context.Context, any) (time.Duration, error) { return 0, nil })

	for key, want := range map[string]bool{
		"item.created": true, "order.shipped": true, "item.deleted": false, "item": false, "": false,
	} {
		if got := reg.Subscribed(key); got != want {
			t.Errorf("Subscribed(%q) = %v, want %v", key, got, want)
		}
	}
}

// rerunDeps are those of a loop whose queue "jobs" handles the rerunnable kind import.
func rerunDeps(t *testing.T, s *memstore.Store[msg], q *memqueue.Queue) worker.Deps[msg] {
	t.Helper()
	reg := registry.New[msg]()
	if err := reg.AddJob("import", job.Spec[msg]{Rerunnable: true, Handler: complete}); err != nil {
		t.Fatal(err)
	}
	return worker.Deps[msg]{
		Service:   service,
		Queues:    []registry.QueueConfig[msg]{{Name: "jobs", Registries: []*registry.Registry[msg]{reg}}},
		OpenQueue: func(context.Context, string) (job.Queue, error) { return q, nil },
		Store:     s,
		Codec:     codec{service: service},
		RunCodec:  runCodec{},
		Logger:    slog.New(slog.DiscardHandler),
	}
}

func rerun(t *testing.T, d worker.Deps[msg], partition, jobID string) error {
	t.Helper()
	l, err := worker.New(d)
	if err != nil {
		t.Fatal(err)
	}
	return l.Rerun(t.Context(), partition, jobID)
}

// A failed job is sent again as a new job whose ID derives from it, with the same message otherwise.
func TestRerun_FailedJob_SentAsNewJob(t *testing.T) {
	m := message()
	s := memstore.New[msg](itemCodec{})
	s.Put(job.Item[msg]{Message: m, Service: service, Status: job.StatusFailed, Attempt: 3})
	q := memqueue.New(memqueue.Options{})

	if err := rerun(t, rerunDeps(t, s, q), "TENANT#t-1", "job-1"); err != nil {
		t.Fatalf("Rerun() error = %v", err)
	}
	sent := q.Messages()
	if len(sent) != 1 {
		t.Fatalf("sent %d", len(sent))
	}
	env, err := codec{service: service}.Decode(sent[0].Body)
	if err != nil {
		t.Fatal(err)
	}
	want := m
	want.ID = rerunID(service, "job-1")
	if env.Job != want || env.ID != want.ID {
		t.Errorf("sent %+v (record %s), want %+v", env.Job, env.ID, want)
	}

	// Once the rerun has an item, the same job isn't sent again.
	s.Put(job.Item[msg]{Message: env.Job, Service: service, Status: job.StatusRunning, Attempt: 1})
	if err := rerun(t, rerunDeps(t, s, q), "TENANT#t-1", "job-1"); err == nil || len(q.Messages()) != 1 {
		t.Errorf("second Rerun() error = %v, sent %d", err, len(q.Messages()))
	}
}

// Rerun needs a RunCodec to build the new job, and sends nothing without one.
func TestRerun_NoRunCodec_Rejected(t *testing.T) {
	s := memstore.New[msg](itemCodec{})
	s.Put(job.Item[msg]{Message: message(), Service: service, Status: job.StatusFailed, Attempt: 3})
	q := memqueue.New(memqueue.Options{})
	d := rerunDeps(t, s, q)
	d.RunCodec = nil
	err := rerun(t, d, "TENANT#t-1", "job-1")
	if err == nil || err.Error() != "gobworker: missing rerun dependencies" {
		t.Errorf("Rerun() error = %v, want gobworker: missing rerun dependencies", err)
	}
	if n := len(q.Messages()); n != 0 {
		t.Errorf("sent %d, want 0", n)
	}
}
