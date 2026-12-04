package gobworker_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker"
	"github.com/sasaron/gobworker/memqueue"
)

// threeQueues has the fixture's registry read from three queues, each with its own concurrency.
func threeQueues(f *fixture) gobworker.Config[msg] {
	regs := []*gobworker.Registry[msg]{f.reg}
	return gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{
		{Name: "imports", Concurrency: 1, Registries: regs},
		{Name: "reports", Concurrency: 2, Registries: regs},
		{Name: "events", Concurrency: 3, Registries: regs},
	}}
}

// New opens every queue the configuration names, in order, and keeps each queue's concurrency.
func TestNew_ThreeQueues_OpensEachWithItsConcurrency(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	var opened []string
	f.deps.OpenQueue = func(_ context.Context, name string) (gobworker.Queue, error) {
		opened = append(opened, name)
		return f.queue, nil
	}
	l, err := gobworker.New(t.Context(), f.deps)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if want := []string{"imports", "reports", "events"}; !slices.Equal(opened, want) {
		t.Errorf("opened = %v, want %v", opened, want)
	}
	if got, want := gobworker.Concurrency(l), []string{"imports=1", "reports=2", "events=3"}; !slices.Equal(got, want) {
		t.Errorf("concurrency = %v, want %v", got, want)
	}
}

// Zero concurrency means one message at a time.
func TestNew_ZeroConcurrency_IsOne(t *testing.T) {
	f := newFixture(t)
	l := f.loop()
	if got, want := gobworker.Concurrency(l), []string{"jobs=1"}; !slices.Equal(got, want) {
		t.Errorf("concurrency = %v, want %v", got, want)
	}
}

// Once handles one message, so it refuses a loop of several queues rather than pick one.
func TestOnce_SeveralQueues_Refused(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	err := f.loop().Once(t.Context())
	if err == nil || err.Error() != "gobworker: Once reads one queue, and the loop has several" {
		t.Errorf("Once() error = %v, want gobworker: Once reads one queue, and the loop has several", err)
	}
}

// A queue's events go to whichever of its registries subscribes to the key.
func TestLoop_EventOfSecondRegistry_Handled(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	second := gobworker.NewRegistry[msg]()
	var got []string
	if err := second.Subscribe("item.created", func(_ context.Context, v any) (gobworker.Result, error) {
		_, s, err := itemName(v)
		got = append(got, s)
		return gobworker.Result{}, err
	}); err != nil {
		t.Fatal(err)
	}
	f.deps.Config.Queues[0].Registries = append(f.deps.Config.Queues[0].Registries, second)
	f.once(t.Context(), 1)
	if !slices.Equal(got, []string{"a"}) {
		t.Errorf("subscriber got %v, want [a]", got)
	}
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v, want [m-0]", got)
	}
}

func handled(context.Context, any) (gobworker.Result, error) { return gobworker.Result{}, nil }

// clashing returns two registries given the same registration.
func clashing(t *testing.T, register func(*gobworker.Registry[msg]) error, periods ...gobworker.Period) []*gobworker.Registry[msg] {
	t.Helper()
	a, b := gobworker.NewRegistry[msg](periods...), gobworker.NewRegistry[msg](periods...)
	for _, r := range []*gobworker.Registry[msg]{a, b} {
		if err := register(r); err != nil {
			t.Fatal(err)
		}
	}
	return []*gobworker.Registry[msg]{a, b}
}

// Validate rejects a configuration that names no queue, names one twice, or gives a queue a
// negative concurrency or registries that could both take one message.
func TestConfig_Validate_Rejects(t *testing.T) {
	one := []*gobworker.Registry[msg]{gobworker.NewRegistry[msg]()}
	hourly := gobworker.Period{Name: "hourly", Every: time.Hour}
	for _, tc := range []struct {
		name   string
		queues func(t *testing.T) []gobworker.QueueConfig[msg]
		want   string
	}{
		{"no queues", func(*testing.T) []gobworker.QueueConfig[msg] { return nil }, "gobworker: no queues configured"},
		{"no name", func(*testing.T) []gobworker.QueueConfig[msg] {
			return []gobworker.QueueConfig[msg]{{Registries: one}}
		}, "gobworker: queue with no name"},
		{"repeated name", func(*testing.T) []gobworker.QueueConfig[msg] {
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: one}, {Name: "jobs", Registries: one}}
		}, "gobworker: queue jobs configured twice"},
		{"negative concurrency", func(*testing.T) []gobworker.QueueConfig[msg] {
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Concurrency: -1, Registries: one}}
		}, "gobworker: queue jobs: concurrency -1 is negative"},
		{"no registry", func(*testing.T) []gobworker.QueueConfig[msg] {
			return []gobworker.QueueConfig[msg]{{Name: "jobs"}}
		}, "gobworker: queue jobs: no registry"},
		{"nil registry", func(*testing.T) []gobworker.QueueConfig[msg] {
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: []*gobworker.Registry[msg]{nil}}}
		}, "gobworker: queue jobs: registry 0 is nil"},
		{"registry listed twice", func(*testing.T) []gobworker.QueueConfig[msg] {
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: []*gobworker.Registry[msg]{one[0], one[0]}}}
		}, "gobworker: queue jobs: registry 1 is listed twice"},
		{"job kind in two registries", func(t *testing.T) []gobworker.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(r *gobworker.Registry[msg]) error {
				return r.AddJob("import", gobworker.Spec[msg]{Handler: complete})
			})
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: regs}}
		}, "gobworker: queue jobs: job kind import is in two registries"},
		{"period in two registries", func(t *testing.T) []gobworker.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(*gobworker.Registry[msg]) error { return nil }, hourly)
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: regs}}
		}, "gobworker: queue jobs: schedule hourly is in two registries"},
		{"event key in two registries", func(t *testing.T) []gobworker.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(r *gobworker.Registry[msg]) error { return r.Subscribe("item.created", handled) })
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: regs}}
		}, "gobworker: queue jobs: event key item.created is in two registries"},
		{"overlapping prefixes in two registries", func(t *testing.T) []gobworker.QueueConfig[msg] {
			t.Helper()
			a, b := gobworker.NewRegistry[msg](), gobworker.NewRegistry[msg]()
			if err := a.SubscribePrefix("item.", handled); err != nil {
				t.Fatal(err)
			}
			if err := b.SubscribePrefix("item.created", handled); err != nil {
				t.Fatal(err)
			}
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: []*gobworker.Registry[msg]{a, b}}}
		}, "gobworker: queue jobs: event key prefix item.created overlaps item. in another registry"},
		{"longer prefix first", func(t *testing.T) []gobworker.QueueConfig[msg] {
			t.Helper()
			a, b := gobworker.NewRegistry[msg](), gobworker.NewRegistry[msg]()
			if err := a.SubscribePrefix("item.created", handled); err != nil {
				t.Fatal(err)
			}
			if err := b.SubscribePrefix("item.", handled); err != nil {
				t.Fatal(err)
			}
			return []gobworker.QueueConfig[msg]{{Name: "jobs", Registries: []*gobworker.Registry[msg]{a, b}}}
		}, "gobworker: queue jobs: event key prefix item. overlaps item.created in another registry"},
		{"job kind on two queues", func(t *testing.T) []gobworker.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(r *gobworker.Registry[msg]) error {
				return r.AddJob("import", gobworker.Spec[msg]{Handler: complete})
			})
			return []gobworker.QueueConfig[msg]{{Name: "a", Registries: regs[:1]}, {Name: "b", Registries: regs[1:]}}
		}, "gobworker: job kind import is on queues a and b"},
		{"schedule on two queues", func(t *testing.T) []gobworker.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(*gobworker.Registry[msg]) error { return nil }, hourly)
			return []gobworker.QueueConfig[msg]{{Name: "a", Registries: regs[:1]}, {Name: "b", Registries: regs[1:]}}
		}, "gobworker: schedule hourly is on queues a and b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := gobworker.Config[msg]{Queues: tc.queues(t)}.Validate()
			if err == nil || err.Error() != tc.want {
				t.Errorf("Validate() error = %v, want %s", err, tc.want)
			}
		})
	}
}

// A registry with only event subscriptions may serve several queues.
func TestConfig_EventRegistryOnSeveralQueues_Accepted(t *testing.T) {
	one := []*gobworker.Registry[msg]{gobworker.NewRegistry[msg]()}
	c := gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{{Name: "a", Registries: one}, {Name: "b", Registries: one}}}
	if err := c.Validate(); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}

// New checks the configuration before it opens any queue.
func TestNew_InvalidConfig_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = gobworker.Config[msg]{}
	_, err := gobworker.New(t.Context(), f.deps)
	if err == nil || err.Error() != "gobworker: no queues configured" {
		t.Errorf("New() error = %v, want gobworker: no queues configured", err)
	}
}

// Without an opener no queue can be read.
func TestNew_NoOpenQueue_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = nil
	_, err := gobworker.New(t.Context(), f.deps)
	if err == nil || err.Error() != "gobworker: missing dependencies" {
		t.Errorf("New() error = %v, want gobworker: missing dependencies", err)
	}
}

// An opener's error is returned with the queue's name.
func TestNew_OpenQueueFails_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = func(context.Context, string) (gobworker.Queue, error) { return nil, errBoom }
	_, err := gobworker.New(t.Context(), f.deps)
	want := "gobworker: can't open queue jobs: boom"
	if err == nil || err.Error() != want || !errors.Is(err, errBoom) {
		t.Errorf("New() error = %q, want %q wrapping errBoom", err, want)
	}
}

// An opener that returns no queue and no error is refused rather than used.
func TestNew_OpenQueueReturnsNil_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = func(context.Context, string) (gobworker.Queue, error) { return nil, nil }
	_, err := gobworker.New(t.Context(), f.deps)
	want := "gobworker: can't open queue jobs: OpenQueue returned no queue"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %q, want %q", err, want)
	}
}

// Each queue's kinds are checked against that queue's own limits.
func TestNew_ReceiveWaitBeyondOneQueue_ErrorNamesThatQueue(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	f.deps.OpenQueue = func(_ context.Context, name string) (gobworker.Queue, error) {
		if name == "reports" {
			return memqueue.New(memqueue.Options{Limits: gobworker.QueueLimits{MaxReceiveWait: time.Second}}), nil
		}
		return f.queue, nil
	}
	_, err := gobworker.New(t.Context(), f.deps)
	want := "gobworker: queue reports: receive wait 20s is longer than the queue's maximum 1s"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A trigger kind of one registry and the same job kind in another can't share a queue.
func TestNew_TriggerKindInAnotherRegistry_Rejected(t *testing.T) {
	f := newFixtureWith(t, gobworker.Options{}, []gobworker.Period{{Name: "hourly", Every: time.Hour}})
	if err := f.reg.AddScheduledFunc("hourly", gobworker.ScheduledFunc{Handler: func(context.Context, time.Time) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	other := gobworker.NewRegistry[msg]()
	if err := other.AddJob("schedule:hourly", gobworker.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	f.deps.Config.Queues[0].Registries = append(f.deps.Config.Queues[0].Registries, other)
	_, err := gobworker.New(t.Context(), f.deps)
	want := "gobworker: queue jobs: job kind schedule:hourly is in two registries, as a job kind or a trigger kind"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A job whose kind is in a queue's second registry is run by that registry's handler.
func TestLoop_JobOfSecondRegistry_Handled(t *testing.T) {
	f := newFixture(t, jobBody(t, message()))
	second := gobworker.NewRegistry[msg]()
	if err := second.AddJob("import", gobworker.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	f.deps.Config.Queues[0].Registries = append(f.deps.Config.Queues[0].Registries, second)
	f.once(t.Context(), 1)
	if got := f.store.item(message()).Status; got != gobworker.StatusSucceeded {
		t.Errorf("status = %s, want %s", got, gobworker.StatusSucceeded)
	}
}

// An exact subscription in a later registry takes the event before a matching prefix in an earlier one.
func TestLoop_ExactKeyInLaterRegistry_BeatsPrefix(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	var got []string
	if err := f.reg.SubscribePrefix("item.", func(context.Context, any) (gobworker.Result, error) {
		got = append(got, "prefix")
		return gobworker.Result{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	second := gobworker.NewRegistry[msg]()
	if err := second.Subscribe("item.created", func(context.Context, any) (gobworker.Result, error) {
		got = append(got, "exact")
		return gobworker.Result{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	f.deps.Config.Queues[0].Registries = append(f.deps.Config.Queues[0].Registries, second)
	f.once(t.Context(), 1)
	if !slices.Equal(got, []string{"exact"}) {
		t.Errorf("handled by %v, want [exact]", got)
	}
}

// errNoImports and errNoEvents stand for drivers' "no such queue" errors.
var (
	errNoImports = errors.New("no queue imports")
	errNoEvents  = errors.New("no queue events")
)

// missingImportsAndEvents opens the fixture's queue except for imports and events, recording the names asked for.
func missingImportsAndEvents(f *fixture, opened *[]string) func(context.Context, string) (gobworker.Queue, error) {
	return func(_ context.Context, name string) (gobworker.Queue, error) {
		*opened = append(*opened, name)
		switch name {
		case "imports":
			return nil, errNoImports
		case "events":
			return nil, errNoEvents
		}
		return f.queue, nil
	}
}

// New refuses to start when configured queues are missing, and names every one with its cause.
func TestNew_MissingQueues_RejectedWithEveryName(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	f.deps.OpenQueue = missingImportsAndEvents(f, new([]string))
	l, err := gobworker.New(t.Context(), f.deps)
	want := "gobworker: can't open queue imports: no queue imports; queue events: no queue events"
	if l != nil || err == nil || err.Error() != want {
		t.Errorf("New() = %v, %q, want no loop and %q", l, err, want)
	}
}

// Every cause stays reachable through errors.Is.
func TestNew_MissingQueues_WrapsEveryCause(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	f.deps.OpenQueue = missingImportsAndEvents(f, new([]string))
	_, err := gobworker.New(t.Context(), f.deps)
	if !errors.Is(err, errNoImports) || !errors.Is(err, errNoEvents) {
		t.Errorf("New() error = %v, want one wrapping errNoImports and errNoEvents", err)
	}
}

// A queue that can't be opened doesn't keep New from trying the rest.
func TestNew_MissingQueue_RestStillOpened(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	var opened []string
	f.deps.OpenQueue = missingImportsAndEvents(f, &opened)
	_, _ = gobworker.New(t.Context(), f.deps)
	if want := []string{"imports", "reports", "events"}; !slices.Equal(opened, want) {
		t.Errorf("opened = %v, want %v", opened, want)
	}
}

// A queue name is printed as it is, even with a formatting verb in it.
func TestNew_MissingQueueWithPercentName_NamedVerbatim(t *testing.T) {
	f := newFixture(t)
	f.deps.Config.Queues[0].Name = "jobs-%d"
	f.deps.OpenQueue = func(context.Context, string) (gobworker.Queue, error) { return nil, errNoEvents }
	_, err := gobworker.New(t.Context(), f.deps)
	want := "gobworker: can't open queue jobs-%d: no queue events"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A missing queue is reported ahead of another queue's limits, as every queue is opened first.
func TestNew_MissingQueueAndQueueOverLimits_MissingReported(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	f.deps.OpenQueue = func(_ context.Context, name string) (gobworker.Queue, error) {
		switch name {
		case "imports":
			return memqueue.New(memqueue.Options{Limits: gobworker.QueueLimits{MaxReceiveWait: time.Second}}), nil
		case "events":
			return nil, errNoEvents
		}
		return f.queue, nil
	}
	_, err := gobworker.New(t.Context(), f.deps)
	want := "gobworker: can't open queue events: no queue events"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A stop during startup is reported as a stop, not as missing queues.
func TestNew_ContextCancelled_ReportedAsStop(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	f.deps.OpenQueue = func(ctx context.Context, _ string) (gobworker.Queue, error) { return nil, ctx.Err() }
	_, err := gobworker.New(ctx, f.deps)
	want := "gobworker: stopped while opening queues: context canceled"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// Each OpenQueue call gets its own CallTimeout.
func TestNew_OpenQueue_EachBoundedByCallTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.deps.Config = threeQueues(f)
		f.deps.Options.CallTimeout = 3 * time.Second
		var left []time.Duration
		f.deps.OpenQueue = func(ctx context.Context, _ string) (gobworker.Queue, error) {
			deadline, _ := ctx.Deadline()
			left = append(left, time.Until(deadline))
			<-ctx.Done()
			return f.queue, nil
		}
		if _, err := gobworker.New(t.Context(), f.deps); err != nil {
			t.Fatal(err)
		}
		if want := []time.Duration{3 * time.Second, 3 * time.Second, 3 * time.Second}; !slices.Equal(left, want) {
			t.Errorf("time left on each OpenQueue context = %v, want %v", left, want)
		}
	})
}
