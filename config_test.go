package gobworker_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/sasaron/gobworker"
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

// Until the loop reads several queues, Run refuses a configuration it would read only part of.
func TestLoop_Run_SeveralQueues_Refused(t *testing.T) {
	f := newFixture(t)
	f.deps.Config = threeQueues(f)
	err := f.loop().Run(t.Context())
	if err == nil || err.Error() != "gobworker: reading several queues or several messages at once is not supported yet" {
		t.Errorf("Run() error = %v, want the not-supported error", err)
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := gobworker.Config[msg]{Queues: tc.queues(t)}.Validate()
			if err == nil || err.Error() != tc.want {
				t.Errorf("Validate() error = %v, want %s", err, tc.want)
			}
		})
	}
}

// One registry may serve several queues.
func TestConfig_Validate_RegistryOnSeveralQueues_Accepted(t *testing.T) {
	one := []*gobworker.Registry[msg]{gobworker.NewRegistry[msg]()}
	c := gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{{Name: "a", Registries: one}, {Name: "b", Registries: one}}}
	if err := c.Validate(); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}
