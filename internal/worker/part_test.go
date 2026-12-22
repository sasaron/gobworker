package worker_test

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/memqueue"
	"github.com/sasaron/gobworker/internal/memstore"
	"github.com/sasaron/gobworker/internal/registry"
	"github.com/sasaron/gobworker/internal/worker"
)

// split is one registry split over two queues: job-long takes the import kind, and event takes the
// plan kind, the hourly schedule and the event subscriptions.
type split struct {
	f      *fixture
	reg    *registry.Registry[msg]
	queues map[string]*memqueue.Queue
	events []string
}

func newSplit(t *testing.T) *split {
	t.Helper()
	sp := &split{f: newFixtureWith(t, schedOpts, nil), reg: registry.New[msg](hourly), queues: map[string]*memqueue.Queue{}}
	for _, n := range []string{"event", "job-long"} {
		sp.queues[n] = memqueue.New(memqueue.Options{Visibility: receiveVisibility, Now: sp.f.clock.Now})
	}
	if err := sp.reg.AddJob("import", job.Spec[msg]{Rerunnable: true, Handler: complete}); err != nil {
		t.Fatal(err)
	}
	if err := sp.reg.AddJob("plan", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	if err := sp.reg.AddScheduledFunc("hourly", 0, func(context.Context, time.Time) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := sp.reg.Subscribe("item.created", func(_ context.Context, v any) (time.Duration, error) {
		_, s, err := itemName(v)
		sp.events = append(sp.events, s)
		return 0, err
	}); err != nil {
		t.Fatal(err)
	}
	sp.f.deps.Queues = []registry.QueueConfig[msg]{
		{Name: "event", Parts: []registry.Part[msg]{{Registry: sp.reg, Jobs: []string{"plan"}, Schedules: []string{"hourly"}, Events: true}}},
		{Name: "job-long", Parts: []registry.Part[msg]{{Registry: sp.reg, Jobs: []string{"import"}}}},
	}
	sp.f.deps.OpenQueue = func(_ context.Context, name string) (job.Queue, error) { return sp.queues[name], nil }
	return sp
}

// kinds lists the job kinds of the messages on a queue.
func (sp *split) kinds(t *testing.T, queue string) []string {
	t.Helper()
	kinds := []string{}
	for _, qm := range sp.queues[queue].Messages() {
		env, err := codec{service: service}.Decode(qm.Body)
		if err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, env.Job.Kind)
	}
	return kinds
}

func (sp *split) send(t *testing.T, queue, body string) {
	t.Helper()
	if err := sp.queues[queue].Send(t.Context(), []byte(body), 0); err != nil {
		t.Fatal(err)
	}
}

// deleted lists the IDs of the deleted messages of a queue.
func (sp *split) deleted(queue string) []string {
	ids := []string{}
	for _, m := range sp.queues[queue].Messages() {
		if m.Deleted {
			ids = append(ids, m.ID)
		}
	}
	return ids
}

// command is a loop on sp's configuration with the default dispatcher, a minute past t0.
func (sp *split) command(t *testing.T) *worker.Loop[msg] {
	t.Helper()
	d := sp.f.deps
	d.Now = func() time.Time { return t0.Add(time.Minute) }
	l, err := worker.New(d)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// The default dispatcher sends each job kind of one registry to the queue whose part names it.
func TestQueueDispatcher_Parts_SendsEachKindToItsQueue(t *testing.T) {
	sp := newSplit(t)
	d, err := worker.NewDispatcher(service, sp.f.deps.Queues, schedOpts, codec{service: service}, sp.f.deps.OpenQueue)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"import", "plan"} {
		if err := d.Dispatch(t.Context(), msg{ID: "job-" + kind, Kind: kind, Tenant: "TENANT#t-1", Actor: "user-1"}); err != nil {
			t.Fatal(err)
		}
	}
	if got := sp.kinds(t, "job-long"); !slices.Equal(got, []string{"import"}) {
		t.Errorf("job-long holds %v, want [import]", got)
	}
	if got := sp.kinds(t, "event"); !slices.Equal(got, []string{"plan"}) {
		t.Errorf("event holds %v, want [plan]", got)
	}
}

// Trigger sends the trigger job to the queue whose part names the schedule.
func TestTrigger_PartWithSchedule_SendsToThatQueue(t *testing.T) {
	sp := newSplit(t)
	if err := sp.command(t).Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
		t.Fatal(err)
	}
	if got := sp.kinds(t, "event"); !slices.Equal(got, []string{"schedule:hourly"}) {
		t.Errorf("event holds %v, want [schedule:hourly]", got)
	}
	if got := sp.kinds(t, "job-long"); len(got) != 0 {
		t.Errorf("job-long holds %v, want nothing", got)
	}
}

// Rerun finds the kind in a part and sends the job to that part's queue.
func TestRerun_KindInPart_SendsToThatQueue(t *testing.T) {
	sp := newSplit(t)
	s := memstore.New[msg](itemCodec{})
	s.Put(job.Item[msg]{Message: msg{ID: "job-1", Kind: "import", Tenant: "TENANT#t-1", Actor: "user-1"}, Service: service, Status: job.StatusFailed, Attempt: 3})
	sp.f.deps.Store = s
	if err := sp.command(t).Rerun(t.Context(), "TENANT#t-1", "job-1"); err != nil {
		t.Fatal(err)
	}
	if got := sp.kinds(t, "job-long"); !slices.Equal(got, []string{"import"}) {
		t.Errorf("job-long holds %v, want [import]", got)
	}
}

// A job of a kind that another queue's part names is kept, as a kind without a handler is.
func TestRun_JobOfKindOnAnotherQueue_Kept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		sp.send(t, "event", jobBody(t, message()))
		runUntilIdle(t, sp.f.loop())
		if got := sp.deleted("event"); len(got) != 0 {
			t.Errorf("deleted = %v, want nothing", got)
		}
		if got := sp.f.store.item(message()).Status; got != "" {
			t.Errorf("status = %q, want no item", got)
		}
	})
}

// A job of the kind a queue's part names runs on that queue.
func TestRun_JobOfKindInPart_Handled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		sp.send(t, "job-long", jobBody(t, message()))
		runUntilIdle(t, sp.f.loop())
		if got := sp.f.store.item(message()).Status; got != job.StatusSucceeded {
			t.Errorf("status = %s, want %s", got, job.StatusSucceeded)
		}
	})
}

// An event on a queue whose part leaves out events is kept, as a key without a subscriber is.
func TestRun_EventOnPartWithoutEvents_Kept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		sp.send(t, "job-long", eventBody(t, "item.created", "a"))
		runUntilIdle(t, sp.f.loop())
		if len(sp.events) != 0 {
			t.Errorf("subscriber got %v, want nothing", sp.events)
		}
		if got := sp.deleted("job-long"); len(got) != 0 {
			t.Errorf("deleted = %v, want nothing", got)
		}
	})
}

// An event on a queue whose part takes events goes to the registry's subscriber.
func TestRun_EventOnPartWithEvents_Handled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		sp.send(t, "event", eventBody(t, "item.created", "a"))
		runUntilIdle(t, sp.f.loop())
		if !slices.Equal(sp.events, []string{"a"}) {
			t.Errorf("subscriber got %v, want [a]", sp.events)
		}
		if got := sp.deleted("event"); !slices.Equal(got, []string{"m-0"}) {
			t.Errorf("deleted = %v, want [m-0]", got)
		}
	})
}

// New copies the names of every part, so a caller's later change to them does not reach Run.
func TestRun_PartNamesChangedAfterNew_UsesThoseGivenToNew(t *testing.T) {
	sp := newSplit(t)
	l := sp.f.loop()
	sp.f.deps.Queues[1].Parts[0].Jobs[0] = "plan"
	if err := worker.Start(t.Context(), l); err != nil {
		t.Errorf("Run() error = %v, want nil", err)
	}
}

// Validate rejects a part that takes nothing or names what its registry lacks, a registry listed
// twice on one queue, and a kind or schedule of a parted registry that no queue takes.
func TestConfig_ValidateParts_Rejects(t *testing.T) {
	reg := registry.New[msg](hourly)
	if err := reg.AddJob("import", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	if err := reg.AddJob("plan", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	if err := reg.AddScheduledFunc("hourly", 0, func(context.Context, time.Time) error { return nil }); err != nil {
		t.Fatal(err)
	}
	all := registry.Part[msg]{Registry: reg, Jobs: []string{"import", "plan"}, Schedules: []string{"hourly"}}
	for _, tc := range []struct {
		name   string
		queues []registry.QueueConfig[msg]
		want   string
	}{
		{"part with no registry", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Events: true}}},
		}, "gobworker: queue jobs: part 0: no registry"},
		{"part that takes nothing", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg}}},
		}, "gobworker: queue jobs: part 0: takes nothing from its registry"},
		{"unknown job kind", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg, Jobs: []string{"imprt"}}}},
		}, "gobworker: queue jobs: part 0: job kind imprt is not in its registry"},
		{"unknown schedule", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg, Schedules: []string{"daily"}}}},
		}, "gobworker: queue jobs: part 0: schedule daily is not in its registry"},
		{"job kind named twice", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg, Jobs: []string{"import", "import"}}}},
		}, "gobworker: queue jobs: part 0: job kind import is named twice"},
		{"schedule named twice", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg, Schedules: []string{"hourly", "hourly"}}}},
		}, "gobworker: queue jobs: part 0: schedule hourly is named twice"},
		{"registry whole and in a part", []registry.QueueConfig[msg]{
			{Name: "jobs", Registries: []*registry.Registry[msg]{reg}, Parts: []registry.Part[msg]{{Registry: reg, Events: true}}},
		}, "gobworker: queue jobs: part 0: registry is listed twice"},
		{"registry in two parts", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{all, {Registry: reg, Events: true}}},
		}, "gobworker: queue jobs: part 1: registry is listed twice"},
		{"job kind on two queues", []registry.QueueConfig[msg]{
			{Name: "a", Parts: []registry.Part[msg]{all}},
			{Name: "b", Parts: []registry.Part[msg]{{Registry: reg, Jobs: []string{"plan"}}}},
		}, "gobworker: job kind plan is on queues a and b"},
		{"schedule on two queues", []registry.QueueConfig[msg]{
			{Name: "a", Parts: []registry.Part[msg]{all}},
			{Name: "b", Parts: []registry.Part[msg]{{Registry: reg, Schedules: []string{"hourly"}}}},
		}, "gobworker: schedule hourly is on queues a and b"},
		{"job kind of an events-only part on no queue", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg, Events: true}}},
		}, "gobworker: job kind import is on no queue, though its registry is"},
		{"job kind on no queue", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg, Jobs: []string{"plan"}, Schedules: []string{"hourly"}}}},
		}, "gobworker: job kind import is on no queue, though its registry is"},
		{"schedule on no queue", []registry.QueueConfig[msg]{
			{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg, Jobs: []string{"import", "plan"}}}},
		}, "gobworker: schedule hourly is on no queue, though its registry is"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := worker.ValidateQueues(tc.queues)
			if err == nil || err.Error() != tc.want {
				t.Errorf("Validate() error = %v, want %s", err, tc.want)
			}
		})
	}
}

// A registry's event subscriptions may stay on no queue, for a service that handles them elsewhere,
// such as through Registry.HandleEvent.
func TestConfig_PartsLeaveOutEvents_Accepted(t *testing.T) {
	reg := registry.New[msg]()
	if err := reg.AddJob("import", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Subscribe("item.created", handled); err != nil {
		t.Fatal(err)
	}
	queues := []registry.QueueConfig[msg]{{Name: "jobs", Parts: []registry.Part[msg]{{Registry: reg, Jobs: []string{"import"}}}}}
	if err := worker.ValidateQueues(queues); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}

// The events of one registry may be taken on several queues, as a registry of events alone may be.
func TestConfig_EventPartsOnSeveralQueues_Accepted(t *testing.T) {
	reg := registry.New[msg]()
	if err := reg.AddJob("import", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	queues := []registry.QueueConfig[msg]{
		{Name: "a", Parts: []registry.Part[msg]{{Registry: reg, Jobs: []string{"import"}, Events: true}}},
		{Name: "b", Parts: []registry.Part[msg]{{Registry: reg, Events: true}}},
	}
	if err := worker.ValidateQueues(queues); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}

// A trigger job runs on the queue whose part names its schedule.
func TestRun_TriggerOnPartWithSchedule_Handled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		if err := sp.command(t).Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
			t.Fatal(err)
		}
		runUntilIdle(t, sp.f.loop())
		if got := sp.deleted("event"); !slices.Equal(got, []string{"m-0"}) {
			t.Errorf("deleted = %v, want [m-0]", got)
		}
	})
}

// A trigger job on a queue whose part leaves out its schedule is kept, as a kind without a handler is.
func TestRun_TriggerOnPartWithoutSchedule_Kept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		if err := sp.command(t).Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
			t.Fatal(err)
		}
		sp.send(t, "job-long", string(sp.queues["event"].Messages()[0].Body))
		runUntilIdle(t, sp.f.loop())
		if got := sp.deleted("job-long"); len(got) != 0 {
			t.Errorf("deleted = %v, want nothing", got)
		}
	})
}

// The units of a long scheduled task in one part go to the queue whose part names their kind.
func TestRun_UnitsOfScheduleInPart_SentToKindsQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		reg := registry.New[msg](hourly)
		if err := reg.AddJob("report", job.Spec[msg]{Handler: complete}); err != nil {
			t.Fatal(err)
		}
		if err := reg.AddScheduledJobs("hourly", "report", func(context.Context, time.Time) ([]registry.Unit[msg], error) {
			return []registry.Unit[msg]{{Key: "t-1", Message: msg{Tenant: "TENANT#t-1"}}}, nil
		}); err != nil {
			t.Fatal(err)
		}
		sp.f.deps.Queues = []registry.QueueConfig[msg]{
			{Name: "event", Parts: []registry.Part[msg]{{Registry: reg, Schedules: []string{"hourly"}}}},
			{Name: "job-long", Parts: []registry.Part[msg]{{Registry: reg, Jobs: []string{"report"}}}},
		}
		if err := sp.command(t).Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
			t.Fatal(err)
		}
		runUntilIdle(t, sp.f.loop())
		if got := sp.kinds(t, "job-long"); !slices.Equal(got, []string{"report"}) {
			t.Errorf("job-long holds %v, want [report]", got)
		}
	})
}

// A scheduler process may build its registry with periods alone: a part that names only the
// schedule still routes Trigger.
func TestTrigger_PeriodsOnlyRegistryInPart_SendsToThatQueue(t *testing.T) {
	sp := newSplit(t)
	reg := registry.New[msg](hourly)
	sp.f.deps.Queues = []registry.QueueConfig[msg]{
		{Name: "event", Parts: []registry.Part[msg]{{Registry: reg, Schedules: []string{"hourly"}}}},
	}
	if err := sp.command(t).Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
		t.Fatal(err)
	}
	if got := sp.kinds(t, "event"); !slices.Equal(got, []string{"schedule:hourly"}) {
		t.Errorf("event holds %v, want [schedule:hourly]", got)
	}
}

// A job kind added to a parted registry after New is on no queue, and Run refuses to start.
func TestRun_JobKindAddedToPartedRegistryAfterNew_Rejected(t *testing.T) {
	sp := newSplit(t)
	l := sp.f.loop()
	if err := sp.reg.AddJob("export", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	err := worker.Start(t.Context(), l)
	want := "gobworker: job kind export is on no queue, though its registry is"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

// New copies the schedules of every part, so a caller's later change to them does not reach Run.
func TestRun_PartSchedulesChangedAfterNew_UsesThoseGivenToNew(t *testing.T) {
	sp := newSplit(t)
	l := sp.f.loop()
	sp.f.deps.Queues[0].Parts[0].Schedules[0] = "daily"
	if err := worker.Start(t.Context(), l); err != nil {
		t.Errorf("Run() error = %v, want nil", err)
	}
}

// A part without events does not take the registry's subscriptions, so another registry of the same
// queue may subscribe to the same key.
func TestConfig_SameKeyInPartWithoutEvents_Accepted(t *testing.T) {
	regs := clashing(t, func(r *registry.Registry[msg]) error { return r.Subscribe("item.created", handled) })
	if err := regs[0].AddJob("import", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	queues := []registry.QueueConfig[msg]{{Name: "jobs", Registries: regs[1:], Parts: []registry.Part[msg]{{Registry: regs[0], Jobs: []string{"import"}}}}}
	if err := worker.ValidateQueues(queues); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}

// A long scheduled task taken through a part is still checked for a queue of its unit kind.
func TestNew_UnitKindOfPartOnNoQueue_Rejected(t *testing.T) {
	sp := newSplit(t)
	reg := registry.New[msg](hourly)
	if err := reg.AddScheduledJobs("hourly", "report", func(context.Context, time.Time) ([]registry.Unit[msg], error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	sp.f.deps.Queues = []registry.QueueConfig[msg]{{Name: "event", Parts: []registry.Part[msg]{{Registry: reg, Schedules: []string{"hourly"}}}}}
	_, err := worker.New(sp.f.deps)
	want := "gobworker: schedule hourly sends units of job kind report, which no queue handles"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// wholeAndEvents has the split registry whole on job-long and its events alone on event.
func wholeAndEvents(sp *split) []registry.QueueConfig[msg] {
	return []registry.QueueConfig[msg]{
		{Name: "event", Parts: []registry.Part[msg]{{Registry: sp.reg, Events: true}}},
		{Name: "job-long", Registries: []*registry.Registry[msg]{sp.reg}},
	}
}

// A registry whole on one queue may have its events taken by a part on another queue too.
func TestRun_EventOnEventsPartOfWholeRegistry_Handled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		sp.f.deps.Queues = wholeAndEvents(sp)
		sp.send(t, "event", eventBody(t, "item.created", "a"))
		runUntilIdle(t, sp.f.loop())
		if !slices.Equal(sp.events, []string{"a"}) {
			t.Errorf("subscriber got %v, want [a]", sp.events)
		}
	})
}

// A job on the queue that takes only the events of a whole registry elsewhere is kept.
func TestRun_JobOnEventsPartOfWholeRegistry_Kept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sp := newSplit(t)
		sp.f.deps.Queues = wholeAndEvents(sp)
		sp.send(t, "event", jobBody(t, message()))
		runUntilIdle(t, sp.f.loop())
		if got := sp.deleted("event"); len(got) != 0 {
			t.Errorf("deleted = %v, want nothing", got)
		}
	})
}
