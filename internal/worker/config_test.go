package worker_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/memqueue"
	"github.com/sasaron/gobworker/internal/registry"
	"github.com/sasaron/gobworker/internal/worker"
)

// threeQueues has the fixture's registry read from three queues, each with its own concurrency.
func threeQueues(f *fixture) []registry.QueueConfig[msg] {
	regs := []*registry.Registry[msg]{f.reg}
	return []registry.QueueConfig[msg]{
		{Name: "imports", Concurrency: 1, Registries: regs},
		{Name: "reports", Concurrency: 2, Registries: regs},
		{Name: "events", Concurrency: 3, Registries: regs},
	}
}

// Run opens every queue the configuration names, in order, and keeps each queue's concurrency.
func TestRun_ThreeQueues_OpensEachWithItsConcurrency(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	var opened []string
	f.deps.OpenQueue = func(_ context.Context, name string) (job.Queue, error) {
		opened = append(opened, name)
		return f.queue, nil
	}
	l, err := build(t.Context(), f.deps)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if want := []string{"imports", "reports", "events"}; !slices.Equal(opened, want) {
		t.Errorf("opened = %v, want %v", opened, want)
	}
	if got, want := worker.Concurrency(l), []string{"imports=1", "reports=2", "events=3"}; !slices.Equal(got, want) {
		t.Errorf("concurrency = %v, want %v", got, want)
	}
}

// Zero concurrency means one message at a time.
func TestRun_ZeroConcurrency_IsOne(t *testing.T) {
	f := newFixture(t)
	l, err := build(t.Context(), f.deps)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := worker.Concurrency(l), []string{"jobs=1"}; !slices.Equal(got, want) {
		t.Errorf("concurrency = %v, want %v", got, want)
	}
}

// Once handles one message, so it refuses a loop of several queues rather than pick one.
func TestOnce_SeveralQueues_Refused(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	err := f.loop().Once(t.Context())
	if err == nil || err.Error() != "gobworker: Once reads one queue, and the loop has several" {
		t.Errorf("Once() error = %v, want gobworker: Once reads one queue, and the loop has several", err)
	}
}

// A queue's events go to whichever of its registries subscribes to the key.
func TestLoop_EventOfSecondRegistry_Handled(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	second := registry.New[msg]()
	var got []string
	if err := second.Subscribe("item.created", func(_ context.Context, v any) (time.Duration, error) {
		_, s, err := itemName(v)
		got = append(got, s)
		return 0, err
	}); err != nil {
		t.Fatal(err)
	}
	f.deps.Queues[0].Registries = append(f.deps.Queues[0].Registries, second)
	f.once(t.Context(), 1)
	if !slices.Equal(got, []string{"a"}) {
		t.Errorf("subscriber got %v, want [a]", got)
	}
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v, want [m-0]", got)
	}
}

//declscope:shared
func handled(context.Context, any) (time.Duration, error) { return 0, nil }

// clashing returns two registries given the same registration.
//
//declscope:shared
func clashing(t *testing.T, register func(*registry.Registry[msg]) error, periods ...job.Period) []*registry.Registry[msg] {
	t.Helper()
	a, b := registry.New[msg](periods...), registry.New[msg](periods...)
	for _, r := range []*registry.Registry[msg]{a, b} {
		if err := register(r); err != nil {
			t.Fatal(err)
		}
	}
	return []*registry.Registry[msg]{a, b}
}

// Validate rejects a configuration that names no queue, names one twice, or gives a queue a
// negative concurrency or registries that could both take one message.
func TestConfig_Validate_Rejects(t *testing.T) {
	one := []*registry.Registry[msg]{registry.New[msg]()}
	hourly := job.Period{Name: "hourly", Every: time.Hour}
	for _, tc := range []struct {
		name   string
		queues func(t *testing.T) []registry.QueueConfig[msg]
		want   string
	}{
		{"no queues", func(*testing.T) []registry.QueueConfig[msg] { return nil }, "gobworker: no queues configured"},
		{"no name", func(*testing.T) []registry.QueueConfig[msg] {
			return []registry.QueueConfig[msg]{{Registries: one}}
		}, "gobworker: queue with no name"},
		{"repeated name", func(*testing.T) []registry.QueueConfig[msg] {
			return []registry.QueueConfig[msg]{{Name: "jobs", Registries: one}, {Name: "jobs", Registries: one}}
		}, "gobworker: queue jobs configured twice"},
		{"negative concurrency", func(*testing.T) []registry.QueueConfig[msg] {
			return []registry.QueueConfig[msg]{{Name: "jobs", Concurrency: -1, Registries: one}}
		}, "gobworker: queue jobs: concurrency -1 is negative"},
		{"no registry", func(*testing.T) []registry.QueueConfig[msg] {
			return []registry.QueueConfig[msg]{{Name: "jobs"}}
		}, "gobworker: queue jobs: no registry"},
		{"nil registry", func(*testing.T) []registry.QueueConfig[msg] {
			return []registry.QueueConfig[msg]{{Name: "jobs", Registries: []*registry.Registry[msg]{nil}}}
		}, "gobworker: queue jobs: registry 0 is nil"},
		{"registry listed twice", func(*testing.T) []registry.QueueConfig[msg] {
			return []registry.QueueConfig[msg]{{Name: "jobs", Registries: []*registry.Registry[msg]{one[0], one[0]}}}
		}, "gobworker: queue jobs: registry 1 is listed twice"},
		{"job kind in two registries", func(t *testing.T) []registry.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(r *registry.Registry[msg]) error {
				return r.AddJob("import", job.Spec[msg]{Handler: complete})
			})
			return []registry.QueueConfig[msg]{{Name: "jobs", Registries: regs}}
		}, "gobworker: queue jobs: job kind import is in two registries"},
		{"period in two registries", func(t *testing.T) []registry.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(*registry.Registry[msg]) error { return nil }, hourly)
			return []registry.QueueConfig[msg]{{Name: "jobs", Registries: regs}}
		}, "gobworker: queue jobs: schedule hourly is in two registries"},
		{"job kind on two queues", func(t *testing.T) []registry.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(r *registry.Registry[msg]) error {
				return r.AddJob("import", job.Spec[msg]{Handler: complete})
			})
			return []registry.QueueConfig[msg]{{Name: "a", Registries: regs[:1]}, {Name: "b", Registries: regs[1:]}}
		}, "gobworker: job kind import is on queues a and b"},
		{"schedule on two queues", func(t *testing.T) []registry.QueueConfig[msg] {
			t.Helper()
			regs := clashing(t, func(*registry.Registry[msg]) error { return nil }, hourly)
			return []registry.QueueConfig[msg]{{Name: "a", Registries: regs[:1]}, {Name: "b", Registries: regs[1:]}}
		}, "gobworker: schedule hourly is on queues a and b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := worker.ValidateQueues(tc.queues(t))
			if err == nil || err.Error() != tc.want {
				t.Errorf("Validate() error = %v, want %s", err, tc.want)
			}
		})
	}
}

// Registries are checked in order, so a clash between earlier registries is reported before a
// later nil one.
func TestConfig_ClashBeforeNilRegistry_ClashReported(t *testing.T) {
	regs := clashing(t, func(r *registry.Registry[msg]) error {
		return r.AddJob("import", job.Spec[msg]{Handler: complete})
	})
	queues := []registry.QueueConfig[msg]{{Name: "jobs", Registries: append(regs, nil)}}
	err := worker.ValidateQueues(queues)
	want := "gobworker: queue jobs: job kind import is in two registries"
	if err == nil || err.Error() != want {
		t.Errorf("Validate() error = %v, want %s", err, want)
	}
}

// A registry with only event subscriptions may serve several queues.
func TestConfig_EventRegistryOnSeveralQueues_Accepted(t *testing.T) {
	one := []*registry.Registry[msg]{registry.New[msg]()}
	queues := []registry.QueueConfig[msg]{{Name: "a", Registries: one}, {Name: "b", Registries: one}}
	if err := worker.ValidateQueues(queues); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}

// New checks the configuration before it opens any queue.
func TestNew_InvalidConfig_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = nil
	_, err := build(t.Context(), f.deps)
	if err == nil || err.Error() != "gobworker: no queues configured" {
		t.Errorf("New() error = %v, want gobworker: no queues configured", err)
	}
}

// Without an opener no queue can be read.
func TestNew_NoOpenQueue_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = nil
	_, err := build(t.Context(), f.deps)
	if err == nil || err.Error() != "gobworker: missing dependencies" {
		t.Errorf("New() error = %v, want gobworker: missing dependencies", err)
	}
}

// An opener's error is returned with the queue's name.
func TestRun_OpenQueueFails_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = func(context.Context, string) (job.Queue, error) { return nil, errBoom }
	_, err := build(t.Context(), f.deps)
	want := "gobworker: can't open queue jobs: boom"
	if err == nil || err.Error() != want || !errors.Is(err, errBoom) {
		t.Errorf("Run() error = %q, want %q wrapping errBoom", err, want)
	}
}

// An opener that returns no queue and no error is refused rather than used.
func TestRun_OpenQueueReturnsNil_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = func(context.Context, string) (job.Queue, error) { return nil, nil }
	_, err := build(t.Context(), f.deps)
	want := "gobworker: can't open queue jobs: OpenQueue returned no queue"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %q, want %q", err, want)
	}
}

// Each queue's kinds are checked against that queue's own limits.
func TestRun_ReceiveWaitBeyondOneQueue_ErrorNamesThatQueue(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	f.deps.OpenQueue = func(_ context.Context, name string) (job.Queue, error) {
		if name == "reports" {
			return memqueue.New(memqueue.Options{Limits: job.QueueLimits{MaxReceiveWait: time.Second}}), nil
		}
		return f.queue, nil
	}
	_, err := build(t.Context(), f.deps)
	want := "gobworker: queue reports: receive wait 20s is longer than the queue's maximum 1s"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

// A trigger kind of one registry and the same job kind in another can't share a queue.
func TestNew_TriggerKindInAnotherRegistry_Rejected(t *testing.T) {
	f := newFixtureWith(t, job.Options{}, []job.Period{{Name: "hourly", Every: time.Hour}})
	if err := f.reg.AddScheduledFunc("hourly", 0, func(context.Context, time.Time) error { return nil }); err != nil {
		t.Fatal(err)
	}
	other := registry.New[msg]()
	if err := other.AddJob("schedule:hourly", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	f.deps.Queues[0].Registries = append(f.deps.Queues[0].Registries, other)
	_, err := worker.New(f.deps)
	want := "gobworker: queue jobs: job kind schedule:hourly is in two registries, as a job kind or a trigger kind"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A job whose kind is in a queue's second registry is run by that registry's handler.
func TestLoop_JobOfSecondRegistry_Handled(t *testing.T) {
	f := newFixture(t, jobBody(t, message()))
	second := registry.New[msg]()
	if err := second.AddJob("import", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	f.deps.Queues[0].Registries = append(f.deps.Queues[0].Registries, second)
	f.once(t.Context(), 1)
	if got := f.store.item(message()).Status; got != job.StatusSucceeded {
		t.Errorf("status = %s, want %s", got, job.StatusSucceeded)
	}
}

// Each registry looks the key up on its own, so a prefix in one and an exact key in another both match.
func TestLoop_PrefixAndExactKeyInTwoRegistries_BothCalled(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	var got []string
	if err := f.reg.SubscribePrefix("item.", func(context.Context, any) (time.Duration, error) {
		got = append(got, "prefix")
		return 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	second := registry.New[msg]()
	if err := second.Subscribe("item.created", func(context.Context, any) (time.Duration, error) {
		got = append(got, "exact")
		return 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	f.deps.Queues[0].Registries = append(f.deps.Queues[0].Registries, second)
	f.once(t.Context(), 1)
	if !slices.Equal(got, []string{"prefix", "exact"}) {
		t.Errorf("handled by %v, want [prefix exact]", got)
	}
}

func TestConfig_EventKeyInTwoRegistries_Accepted(t *testing.T) {
	regs := clashing(t, func(r *registry.Registry[msg]) error { return r.Subscribe("item.created", handled) })
	if err := worker.ValidateQueues([]registry.QueueConfig[msg]{{Name: "jobs", Registries: regs}}); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}

func TestConfig_OverlappingPrefixesInTwoRegistries_Accepted(t *testing.T) {
	a, b := registry.New[msg](), registry.New[msg]()
	if err := a.SubscribePrefix("item.", handled); err != nil {
		t.Fatal(err)
	}
	if err := b.SubscribePrefix("item.created", handled); err != nil {
		t.Fatal(err)
	}
	if err := worker.ValidateQueues([]registry.QueueConfig[msg]{{Name: "jobs", Registries: []*registry.Registry[msg]{a, b}}}); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}

type subscriberFunc = func(context.Context, any) (time.Duration, error)

// twoSubscribers has the fixture's registry and a second one subscribe to item.created, and
// returns the names of the subscribers called, in order.
func twoSubscribers(t *testing.T, f *fixture, first, second subscriberFunc) *[]string {
	t.Helper()
	var called []string
	other := registry.New[msg]()
	for _, s := range []struct {
		reg  *registry.Registry[msg]
		name string
		fn   subscriberFunc
	}{{f.reg, "first", first}, {other, "second", second}} {
		err := s.reg.Subscribe("item.created", func(ctx context.Context, v any) (time.Duration, error) {
			called = append(called, s.name)
			return s.fn(ctx, v)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	f.deps.Queues[0].Registries = append(f.deps.Queues[0].Registries, other)
	return &called
}

func boom(context.Context, any) (time.Duration, error) { return 0, errBoom }

func TestLoop_EventKeyInTwoRegistries_BothCalledInOrder(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	called := twoSubscribers(t, f, handled, handled)
	f.once(t.Context(), 1)
	if !slices.Equal(*called, []string{"first", "second"}) {
		t.Errorf("called = %v, want [first second]", *called)
	}
}

func TestLoop_EventKeyInTwoRegistries_DeletedAfterBoth(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	twoSubscribers(t, f, handled, handled)
	f.once(t.Context(), 1)
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v, want [m-0]", got)
	}
}

func TestLoop_FirstSubscriberFails_SecondStillCalled(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	called := twoSubscribers(t, f, boom, handled)
	f.once(t.Context(), 1)
	if !slices.Equal(*called, []string{"first", "second"}) {
		t.Errorf("called = %v, want [first second]", *called)
	}
}

func TestLoop_OneOfTwoSubscribersFails_VisibilityExtended(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second subscriberFunc
	}{
		{"first", boom, handled},
		{"second", handled, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, eventBody(t, "item.created", "a"))
			twoSubscribers(t, f, tc.first, tc.second)
			f.once(t.Context(), 1)
			if got := f.visibility("m-0"); got != 30*time.Second {
				t.Errorf("visibility = %v, want 30s", got)
			}
			if got := f.deleted(); len(got) != 0 {
				t.Errorf("deleted = %v, want none", got)
			}
		})
	}
}

// No success is recorded, so the subscriber that handled the event gets it again.
func TestLoop_RedeliveredAfterOneSubscriberFailed_BothCalledAgain(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	called := twoSubscribers(t, f, handled, boom)
	f.once(t.Context(), 1)
	f.clock.set(t0.Add(30 * time.Second))
	f.once(t.Context(), 1)
	if !slices.Equal(*called, []string{"first", "second", "first", "second"}) {
		t.Errorf("called = %v, want [first second first second]", *called)
	}
}

func TestLoop_OneSubscriberFailsOtherRequeues_NotRequeued(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	twoSubscribers(t, f, boom, func(context.Context, any) (time.Duration, error) { return time.Minute, nil })
	f.once(t.Context(), 1)
	if got := f.requeued(); len(got) != 0 {
		t.Errorf("requeue delays = %v, want none", got)
	}
}

func TestLoop_TwoSubscribersRequeue_LongestWaitUsed(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	twoSubscribers(t, f,
		func(context.Context, any) (time.Duration, error) { return 2 * time.Minute, nil },
		func(context.Context, any) (time.Duration, error) { return time.Minute, nil },
	)
	f.once(t.Context(), 1)
	if got := f.requeued(); !slices.Equal(got, []time.Duration{2 * time.Minute}) {
		t.Errorf("requeue delays = %v, want [2m0s]", got)
	}
}

// The first failure settles the message: an unreadable body keeps it as received.
func TestLoop_UnreadableThenFailure_VisibilityLeft(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	twoSubscribers(t, f, func(context.Context, any) (time.Duration, error) { return 0, job.ErrUnreadable }, boom)
	f.once(t.Context(), 1)
	if got := f.visibility("m-0"); got != receiveVisibility {
		t.Errorf("visibility = %v, want 17s", got)
	}
}

func TestLoop_TwoSubscribersFail_SecondFailureLogged(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "a"))
	twoSubscribers(t, f, boom, func(context.Context, any) (time.Duration, error) { return 0, errors.New("second failed") })
	f.once(t.Context(), 1)
	if log := f.log.String(); !strings.Contains(log, `msg="another subscriber failed too"`) || !strings.Contains(log, `error="second failed"`) {
		t.Errorf("log = %s, want the second failure logged", log)
	}
}

// errNoImports and errNoEvents stand for drivers' "no such queue" errors.
var (
	errNoImports = errors.New("no queue imports")
	errNoEvents  = errors.New("no queue events")
)

// missingImportsAndEvents opens the fixture's queue except for imports and events, recording the names asked for.
func missingImportsAndEvents(f *fixture, opened *[]string) func(context.Context, string) (job.Queue, error) {
	return func(_ context.Context, name string) (job.Queue, error) {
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

// Run refuses to start when configured queues are missing, and names every one with its cause.
func TestRun_MissingQueues_RejectedWithEveryName(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	f.deps.OpenQueue = missingImportsAndEvents(f, new([]string))
	l, err := build(t.Context(), f.deps)
	want := "gobworker: can't open queue imports: no queue imports; queue events: no queue events"
	if l != nil || err == nil || err.Error() != want {
		t.Errorf("Run() = %v, %q, want no loop and %q", l, err, want)
	}
}

// Every cause stays reachable through errors.Is.
func TestRun_MissingQueues_WrapsEveryCause(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	f.deps.OpenQueue = missingImportsAndEvents(f, new([]string))
	_, err := build(t.Context(), f.deps)
	if !errors.Is(err, errNoImports) || !errors.Is(err, errNoEvents) {
		t.Errorf("Run() error = %v, want one wrapping errNoImports and errNoEvents", err)
	}
}

// A queue that can't be opened doesn't keep Run from trying the rest.
func TestRun_MissingQueue_RestStillOpened(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	var opened []string
	f.deps.OpenQueue = missingImportsAndEvents(f, &opened)
	_, _ = build(t.Context(), f.deps)
	if want := []string{"imports", "reports", "events"}; !slices.Equal(opened, want) {
		t.Errorf("opened = %v, want %v", opened, want)
	}
}

// A queue name is printed as it is, even with a formatting verb in it.
func TestRun_MissingQueueWithPercentName_NamedVerbatim(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues[0].Name = "jobs-%d"
	f.deps.OpenQueue = func(context.Context, string) (job.Queue, error) { return nil, errNoEvents }
	_, err := build(t.Context(), f.deps)
	want := "gobworker: can't open queue jobs-%d: no queue events"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

// A missing queue is reported ahead of another queue's limits, as every queue is opened first.
func TestRun_MissingQueueAndQueueOverLimits_MissingReported(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	f.deps.OpenQueue = func(_ context.Context, name string) (job.Queue, error) {
		switch name {
		case "imports":
			return memqueue.New(memqueue.Options{Limits: job.QueueLimits{MaxReceiveWait: time.Second}}), nil
		case "events":
			return nil, errNoEvents
		}
		return f.queue, nil
	}
	_, err := build(t.Context(), f.deps)
	want := "gobworker: can't open queue events: no queue events"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

// A stop during startup is reported as a stop, not as missing queues.
func TestRun_ContextCancelled_ReportedAsStop(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	f.deps.OpenQueue = func(ctx context.Context, _ string) (job.Queue, error) { return nil, ctx.Err() }
	_, err := build(ctx, f.deps)
	want := "gobworker: stopped while opening queues: context canceled"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

// Each OpenQueue call gets its own CallTimeout.
func TestRun_OpenQueue_EachBoundedByCallTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.deps.Queues = threeQueues(f)
		f.deps.Options.CallTimeout = 3 * time.Second
		var left []time.Duration
		f.deps.OpenQueue = func(ctx context.Context, _ string) (job.Queue, error) {
			deadline, _ := ctx.Deadline()
			left = append(left, time.Until(deadline))
			<-ctx.Done()
			return f.queue, nil
		}
		if _, err := build(t.Context(), f.deps); err != nil {
			t.Fatal(err)
		}
		if want := []time.Duration{3 * time.Second, 3 * time.Second, 3 * time.Second}; !slices.Equal(left, want) {
			t.Errorf("time left on each OpenQueue context = %v, want %v", left, want)
		}
	})
}

// A job kind that is the trigger kind of a schedule in its own registry is refused before any I/O.
func TestNew_TriggerKindInSameRegistry_Rejected(t *testing.T) {
	f := newFixtureWith(t, job.Options{}, []job.Period{{Name: "hourly", Every: time.Hour}})
	if err := f.reg.AddJob("schedule:hourly", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	_, err := worker.New(f.deps)
	if want := "gobworker: job kind schedule:hourly is also the trigger kind of schedule hourly"; err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A job kind registered after New would be missing from the routes Trigger and Rerun use.
func TestRun_JobKindAddedAfterNew_Rejected(t *testing.T) {
	f := newFixture(t)
	l, err := worker.New(f.deps)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.reg.AddJob("export", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	err = worker.Start(t.Context(), l)
	if want := "gobworker: job kinds or schedules were registered after New"; err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

// A long scheduled task registered after New is held to the unit kind check of New.
func TestRun_UnitKindOnNoQueueAddedAfterNew_Rejected(t *testing.T) {
	f := newFixtureWith(t, job.Options{}, []job.Period{{Name: "hourly", Every: time.Hour}})
	l, err := worker.New(f.deps)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.reg.AddScheduledJobs("hourly", "nowhere", func(context.Context, time.Time) ([]registry.Unit[msg], error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	err = worker.Start(t.Context(), l)
	if want := "gobworker: schedule hourly sends units of job kind nowhere, which no queue handles"; err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

// New keeps its own copy of Deps.Queues, so a later change by the caller doesn't reach Run.
func TestRun_QueuesChangedAfterNew_OpensQueuesGivenToNew(t *testing.T) {
	f := newFixture(t)
	var opened []string
	f.deps.OpenQueue = func(_ context.Context, name string) (job.Queue, error) {
		opened = append(opened, name)
		return f.queue, nil
	}
	l, err := worker.New(f.deps)
	if err != nil {
		t.Fatal(err)
	}
	f.deps.Queues[0].Name = "other"
	if err := worker.Start(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	if want := []string{"jobs"}; !slices.Equal(opened, want) {
		t.Errorf("opened %v, want %v", opened, want)
	}
}

// After a failed start, the next one opens only the queues that failed.
func TestRun_StartRetried_OpensOnlyFailedQueues(t *testing.T) {
	f := newFixture(t)
	f.deps.Queues = threeQueues(f)
	var opened []string
	fail := true
	f.deps.OpenQueue = func(_ context.Context, name string) (job.Queue, error) {
		opened = append(opened, name)
		if name == "reports" && fail {
			fail = false
			return nil, errBoom
		}
		return f.queue, nil
	}
	l, err := worker.New(f.deps)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(t.Context(), l); err == nil {
		t.Fatal("first Start() error = nil")
	}
	if err := worker.Start(t.Context(), l); err != nil {
		t.Fatalf("second Start() error = %v", err)
	}
	if want := []string{"imports", "reports", "events", "reports"}; !slices.Equal(opened, want) {
		t.Errorf("opened %v, want %v", opened, want)
	}
}

const noReceiveLimit = `level=WARN msg="queue reports no receive limit; a kept message returns for as long as the queue retains it" queue=jobs`

func TestRun_QueueWithoutReceiveLimit_LogsWarning(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = func(context.Context, string) (job.Queue, error) {
		return memqueue.New(memqueue.Options{}), nil
	}

	if _, err := build(t.Context(), f.deps); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if log := f.log.String(); !strings.Contains(log, noReceiveLimit) {
		t.Errorf("log = %s, want %s", log, noReceiveLimit)
	}
}

func TestRun_QueueWithReceiveLimit_LogsNoWarning(t *testing.T) {
	f := newFixture(t)

	if _, err := build(t.Context(), f.deps); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if log := f.log.String(); strings.Contains(log, "no receive limit") {
		t.Errorf("log = %s, want no warning", log)
	}
}

const unknownReceiveLimit = `level=WARN msg="queue's receive limit is unknown; the last receive is not marked, and a queue without a limit is not reported" queue=jobs reason="the policy can't be read"`

func unknownLimit(context.Context, string) (job.Queue, error) {
	return memqueue.New(memqueue.Options{Limits: job.QueueLimits{MaxReceivesUnknown: "the policy can't be read"}}), nil
}

func TestRun_QueueWithUnknownReceiveLimit_LogsWarningWithTheReason(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = unknownLimit

	if _, err := build(t.Context(), f.deps); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if log := f.log.String(); !strings.Contains(log, unknownReceiveLimit) {
		t.Errorf("log = %s, want %s", log, unknownReceiveLimit)
	}
}

func TestRun_QueueWithUnknownReceiveLimit_DoesNotLogThatItHasNone(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = unknownLimit

	if _, err := build(t.Context(), f.deps); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if log := f.log.String(); strings.Contains(log, "no receive limit") {
		t.Errorf("log = %s, want no warning of a missing limit", log)
	}
}

func TestRun_ReceiveLimitKnownAndUnknown_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = func(context.Context, string) (job.Queue, error) {
		return memqueue.New(memqueue.Options{Limits: job.QueueLimits{MaxReceives: 5, MaxReceivesUnknown: "the policy can't be read"}}), nil
	}

	_, err := build(t.Context(), f.deps)
	want := "gobworker: queue jobs: the queue reports maximum receives 5 and that it is unknown"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

func TestRun_NegativeReceiveLimit_Rejected(t *testing.T) {
	f := newFixture(t)
	f.deps.OpenQueue = func(context.Context, string) (job.Queue, error) {
		return memqueue.New(memqueue.Options{Limits: job.QueueLimits{MaxReceives: -1}}), nil
	}

	_, err := build(t.Context(), f.deps)
	want := "gobworker: queue jobs: the queue's maximum receives -1 is negative"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}
