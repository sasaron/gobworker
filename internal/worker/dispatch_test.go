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

// routed is a configuration of two queues: imports holds the hourly schedule, whose units are reports,
// and reports holds the report kind.
type routed struct {
	f      *fixture
	queues map[string]*memqueue.Queue
	opens  []string
}

func newRouted(t *testing.T) *routed {
	t.Helper()
	rt := &routed{f: newFixtureWith(t, schedOpts, nil), queues: map[string]*memqueue.Queue{}}
	for _, n := range []string{"imports", "reports"} {
		rt.queues[n] = memqueue.New(memqueue.Options{Now: rt.f.clock.Now})
	}
	imports := registry.New[msg](hourly)
	if err := imports.AddScheduledJobs("hourly", "report", func(context.Context, time.Time) ([]registry.Unit[msg], error) {
		return []registry.Unit[msg]{{Key: "t-1", Message: msg{Tenant: "TENANT#t-1"}}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	reports := registry.New[msg]()
	if err := reports.AddJob("report", job.Spec[msg]{Rerunnable: true, Handler: complete}); err != nil {
		t.Fatal(err)
	}
	rt.f.deps.Queues = []registry.QueueConfig[msg]{
		{Name: "imports", Registries: []*registry.Registry[msg]{imports}},
		{Name: "reports", Registries: []*registry.Registry[msg]{reports}},
	}
	rt.f.deps.OpenQueue = func(_ context.Context, name string) (job.Queue, error) { return rt.queues[name], nil }
	return rt
}

// dispatcher is the default dispatcher on rt's configuration, recording the queues it opens.
func (rt *routed) dispatcher(t *testing.T) *worker.QueueDispatcher[msg] {
	t.Helper()
	d, err := worker.NewDispatcher(service, rt.f.deps.Queues, schedOpts, codec{service: service}, func(_ context.Context, name string) (job.Queue, error) {
		rt.opens = append(rt.opens, name)
		return rt.queues[name], nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// kinds lists the job kinds of the messages on a queue.
func (rt *routed) kinds(t *testing.T, queue string) []string {
	t.Helper()
	kinds := []string{}
	for _, qm := range rt.queues[queue].Messages() {
		env, err := codec{service: service}.Decode(qm.Body)
		if err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, env.Job.Kind)
	}
	return kinds
}

// command is a loop on rt's configuration as a command process runs it: with the default
// dispatcher, recording the queues it opens, a minute past t0.
func (rt *routed) command(t *testing.T) *worker.Loop[msg] {
	t.Helper()
	d := rt.f.deps
	d.Dispatch = nil
	d.Now = func() time.Time { return t0.Add(time.Minute) }
	d.OpenQueue = func(_ context.Context, name string) (job.Queue, error) {
		rt.opens = append(rt.opens, name)
		return rt.queues[name], nil
	}
	l, err := worker.New(d)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func (rt *routed) trigger(t *testing.T) {
	t.Helper()
	if err := rt.command(t).Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
		t.Fatal(err)
	}
}

// Trigger sends the trigger job to the queue whose registry holds the schedule.
func TestTrigger_QueueDispatcher_SendsToScheduleQueue(t *testing.T) {
	rt := newRouted(t)
	rt.trigger(t)
	if got := rt.kinds(t, "imports"); !slices.Equal(got, []string{"schedule:hourly"}) {
		t.Errorf("imports holds %v, want [schedule:hourly]", got)
	}
	if got := rt.kinds(t, "reports"); len(got) != 0 {
		t.Errorf("reports holds %v, want nothing", got)
	}
}

// The units of a long scheduled task go to the queue of their kind, not the queue of the trigger job.
func TestRun_ScheduledUnits_SentToTheirKindsQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newRouted(t)
		rt.trigger(t)
		runUntilIdle(t, rt.f.loop())
		if got := rt.kinds(t, "reports"); !slices.Equal(got, []string{"report"}) {
			t.Errorf("reports holds %v, want [report]", got)
		}
		if got := rt.kinds(t, "imports"); !slices.Equal(got, []string{"schedule:hourly"}) {
			t.Errorf("imports holds %v, want only the trigger job", got)
		}
	})
}

// A rerun goes to the queue of the failed job's kind.
func TestRerun_QueueDispatcher_SendsToKindsQueue(t *testing.T) {
	rt := newRouted(t)
	s := memstore.New[msg](itemCodec{})
	s.Put(job.Item[msg]{Message: msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"}, Service: service, Status: job.StatusFailed, Attempt: 3})
	rt.f.deps.Store = s
	if err := rt.command(t).Rerun(t.Context(), "TENANT#t-1", "job-1"); err != nil {
		t.Fatal(err)
	}
	if got := rt.kinds(t, "reports"); !slices.Equal(got, []string{"report"}) {
		t.Errorf("reports holds %v, want [report]", got)
	}
	if got := rt.kinds(t, "imports"); len(got) != 0 {
		t.Errorf("imports holds %v, want nothing", got)
	}
}

// outbox records the jobs it is given instead of sending them; Deps.Dispatch takes its method.
type outbox struct{ jobs []msg }

func (o *outbox) Dispatch(_ context.Context, m msg) error {
	o.jobs = append(o.jobs, m)
	return nil
}

// A caller's dispatcher receives the units as messages, and no queue gets them.
func TestRun_DepsDispatcher_ReceivesUnits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newRouted(t)
		o := &outbox{}
		rt.f.deps.Dispatch = o.Dispatch
		rt.trigger(t)
		runUntilIdle(t, rt.f.loop())
		want := []msg{{ID: scheduledID(service, "report", "hourly", t0, "t-1"), Kind: "report", Tenant: "TENANT#t-1", Actor: "hourly"}}
		if !slices.Equal(o.jobs, want) {
			t.Errorf("dispatched %+v, want %+v", o.jobs, want)
		}
		if got := rt.kinds(t, "reports"); len(got) != 0 {
			t.Errorf("reports holds %v, want nothing", got)
		}
	})
}

// With the default dispatcher, New refuses units of a kind no queue handles.
func TestNew_UnitKindOnNoQueue_Rejected(t *testing.T) {
	rt := newRouted(t)
	rt.f.deps.Queues = rt.f.deps.Queues[:1]
	_, err := build(t.Context(), rt.f.deps)
	want := "gobworker: schedule hourly sends units of job kind report, which no queue handles"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A caller's dispatcher may take units of a kind no queue handles, as an outbox may route it elsewhere.
func TestNew_UnitKindOnNoQueueWithDepsDispatcher_Accepted(t *testing.T) {
	rt := newRouted(t)
	rt.f.deps.Queues = rt.f.deps.Queues[:1]
	rt.f.deps.Dispatch = (&outbox{}).Dispatch
	if _, err := build(t.Context(), rt.f.deps); err != nil {
		t.Errorf("New() error = %v, want nil", err)
	}
}

// A job kind on one queue that is the trigger kind of a schedule on another has two destinations.
func TestNew_JobKindIsTriggerKindOfAnotherQueue_Rejected(t *testing.T) {
	rt := newRouted(t)
	clash := registry.New[msg]()
	if err := clash.AddJob("schedule:hourly", job.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	rt.f.deps.Queues[1].Registries = append(rt.f.deps.Queues[1].Registries, clash)
	_, err := build(t.Context(), rt.f.deps)
	want := "gobworker: job kind schedule:hourly on queue reports is the trigger kind of schedule hourly on queue imports"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// The dispatcher opens no queue before its first job.
func TestNewDispatcher_NoJob_OpensNothing(t *testing.T) {
	rt := newRouted(t)
	rt.dispatcher(t)
	if len(rt.opens) != 0 {
		t.Errorf("opened %v, want nothing", rt.opens)
	}
}

// The dispatcher opens the queue of a kind once, however many jobs it sends there.
func TestQueueDispatcher_TwoJobs_OpensTheirQueueOnce(t *testing.T) {
	rt := newRouted(t)
	d := rt.dispatcher(t)
	for _, id := range []string{"job-1", "job-2"} {
		if err := d.Dispatch(t.Context(), msg{ID: id, Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"}); err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"reports"}; !slices.Equal(rt.opens, want) {
		t.Errorf("opened %v, want %v", rt.opens, want)
	}
}

// A kind that no queue handles is refused and sent nowhere.
func TestQueueDispatcher_UnknownKind_Rejected(t *testing.T) {
	rt := newRouted(t)
	err := rt.dispatcher(t).Dispatch(t.Context(), msg{ID: "job-1", Kind: "export", Tenant: "TENANT#t-1", Actor: "user-1"})
	if want := "gobworker: no queue handles job kind export"; err == nil || err.Error() != want {
		t.Errorf("Dispatch() error = %v, want %s", err, want)
	}
	if len(rt.opens) != 0 {
		t.Errorf("opened %v, want nothing", rt.opens)
	}
}

// A queue that can't be opened is told apart from a send that fails.
func TestQueueDispatcher_OpenFails_NamesTheQueue(t *testing.T) {
	d, err := worker.NewDispatcher(service, newRouted(t).f.deps.Queues, schedOpts, codec{service: service}, func(context.Context, string) (job.Queue, error) {
		return nil, errBoom
	})
	if err != nil {
		t.Fatal(err)
	}
	err = d.Dispatch(t.Context(), msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"})
	if want := "gobworker: can't open queue reports: boom"; err == nil || err.Error() != want {
		t.Errorf("Dispatch() error = %v, want %s", err, want)
	}
}

// NewDispatcher needs a service, a codec and an opener.
func TestNewDispatcher_MissingDependency_Rejected(t *testing.T) {
	open := func(context.Context, string) (job.Queue, error) { return nil, nil }
	for _, tc := range []struct {
		name    string
		service string
		codec   job.Codec[msg]
		open    func(context.Context, string) (job.Queue, error)
	}{
		{"no service", "", codec{service: service}, open},
		{"no codec", service, nil, open},
		{"no opener", service, codec{service: service}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := worker.NewDispatcher(tc.service, newRouted(t).f.deps.Queues, schedOpts, tc.codec, tc.open)
			if want := "gobworker: missing dispatcher dependencies"; err == nil || err.Error() != want {
				t.Errorf("NewDispatcher() error = %v, want %s", err, want)
			}
		})
	}
}

// failingSender fails every send; the dispatcher calls nothing else.
type failingSender struct{ job.Queue }

func (failingSender) Send(context.Context, []byte, time.Duration) error { return errBoom }

// A send that fails names the queue apart from a failed open.
func TestQueueDispatcher_SendFails_NamesTheQueue(t *testing.T) {
	d, err := worker.NewDispatcher(service, newRouted(t).f.deps.Queues, schedOpts, codec{service: service}, func(context.Context, string) (job.Queue, error) {
		return failingSender{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = d.Dispatch(t.Context(), msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"})
	if want := "gobworker: can't send to queue reports: boom"; err == nil || err.Error() != want {
		t.Errorf("Dispatch() error = %v, want %s", err, want)
	}
}

// An opener that returns no queue and no error fails the job instead of panicking.
func TestQueueDispatcher_OpenReturnsNoQueue_Fails(t *testing.T) {
	d, err := worker.NewDispatcher(service, newRouted(t).f.deps.Queues, schedOpts, codec{service: service}, func(context.Context, string) (job.Queue, error) {
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = d.Dispatch(t.Context(), msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"})
	if want := "gobworker: can't open queue reports: open returned no queue"; err == nil || err.Error() != want {
		t.Errorf("Dispatch() error = %v, want %s", err, want)
	}
}

// A queue that failed to open is opened again on the next job.
func TestQueueDispatcher_OpenFailedOnce_RetriedOnNextJob(t *testing.T) {
	rt := newRouted(t)
	fail := true
	d, err := worker.NewDispatcher(service, rt.f.deps.Queues, schedOpts, codec{service: service}, func(_ context.Context, name string) (job.Queue, error) {
		if fail {
			fail = false
			return nil, errBoom
		}
		return rt.queues[name], nil
	})
	if err != nil {
		t.Fatal(err)
	}
	job := msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"}
	_ = d.Dispatch(t.Context(), job)
	if err := d.Dispatch(t.Context(), job); err != nil {
		t.Errorf("second Dispatch() error = %v, want nil", err)
	}
}

// A slow open of one queue does not hold up jobs for a queue already open.
func TestQueueDispatcher_SlowOpen_OtherQueueSends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newRouted(t)
		hold := make(chan struct{})
		d, err := worker.NewDispatcher(service, rt.f.deps.Queues, schedOpts, codec{service: service}, func(_ context.Context, name string) (job.Queue, error) {
			if name == "imports" {
				<-hold
			}
			return rt.queues[name], nil
		})
		if err != nil {
			t.Fatal(err)
		}
		report := msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"}
		if err := d.Dispatch(t.Context(), report); err != nil {
			t.Fatal(err)
		}
		go func() {
			_ = d.Dispatch(t.Context(), msg{ID: "trigger-1", Kind: "schedule:hourly", Tenant: "GLOBAL", Actor: "hourly"})
		}()
		synctest.Wait()
		report.ID = "job-2"
		if err := d.Dispatch(t.Context(), report); err != nil {
			t.Errorf("Dispatch() while imports opens: error = %v, want nil", err)
		}
		close(hold)
	})
}

// A job waiting for its queue to open gives up when its own context ends.
func TestQueueDispatcher_WaitingForOpen_StopsAtItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newRouted(t)
		hold := make(chan struct{})
		d, err := worker.NewDispatcher(service, rt.f.deps.Queues, schedOpts, codec{service: service}, func(_ context.Context, name string) (job.Queue, error) {
			<-hold
			return rt.queues[name], nil
		})
		if err != nil {
			t.Fatal(err)
		}
		job := msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"}
		go func() { _ = d.Dispatch(t.Context(), job) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		job.ID = "job-2"
		err = d.Dispatch(ctx, job)
		if want := "gobworker: can't open queue reports: context deadline exceeded"; err == nil || err.Error() != want {
			t.Errorf("Dispatch() error = %v, want %s", err, want)
		}
		close(hold)
	})
}

// With a TriggerPrefix of its own, the trigger job still goes to the queue of its schedule.
func TestTrigger_OwnTriggerPrefix_SendsToScheduleQueue(t *testing.T) {
	rt := newRouted(t)
	opts := schedOpts
	opts.TriggerPrefix = "cron:"
	rt.f.deps.Options = opts
	if err := rt.command(t).Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
		t.Fatal(err)
	}
	if got := rt.kinds(t, "imports"); !slices.Equal(got, []string{"cron:hourly"}) {
		t.Errorf("imports holds %v, want [cron:hourly]", got)
	}
}

// The loop sends units on the queues New opened, without opening them again.
func TestRun_DefaultDispatcher_OpensNoQueueAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newRouted(t)
		var opened []string
		rt.f.deps.OpenQueue = func(_ context.Context, name string) (job.Queue, error) {
			opened = append(opened, name)
			return rt.queues[name], nil
		}
		rt.trigger(t)
		runUntilIdle(t, rt.f.loop())
		if want := []string{"imports", "reports"}; !slices.Equal(opened, want) {
			t.Errorf("OpenQueue called for %v, want %v", opened, want)
		}
	})
}

// A unit kind that is only a trigger kind has no job handler, so New refuses it.
func TestNew_UnitKindIsTriggerKind_Rejected(t *testing.T) {
	rt := newRouted(t)
	units := registry.New[msg](daily)
	if err := units.AddScheduledJobs("daily", "schedule:hourly", func(context.Context, time.Time) ([]registry.Unit[msg], error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	rt.f.deps.Queues[1].Registries = append(rt.f.deps.Queues[1].Registries, units)
	_, err := build(t.Context(), rt.f.deps)
	want := "gobworker: schedule daily sends units of job kind schedule:hourly, which no queue handles"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A unit kind no queue handles is reported before any queue is opened.
func TestNew_UnitKindOnNoQueueAndOpenFails_UnitKindReported(t *testing.T) {
	rt := newRouted(t)
	rt.f.deps.Queues = rt.f.deps.Queues[:1]
	rt.f.deps.OpenQueue = func(context.Context, string) (job.Queue, error) { return nil, errBoom }
	_, err := build(t.Context(), rt.f.deps)
	want := "gobworker: schedule hourly sends units of job kind report, which no queue handles"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A queue named twice is refused by New, before Trigger or Rerun can read the store.
func TestNew_QueueConfiguredTwice_Rejected(t *testing.T) {
	rt := newRouted(t)
	rt.f.deps.Queues = append(rt.f.deps.Queues, registry.QueueConfig[msg]{Name: "reports", Registries: rt.f.deps.Queues[1].Registries})
	_, err := worker.New(rt.f.deps)
	if want := "gobworker: queue reports configured twice"; err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A refused Trigger opens no queue.
func TestTrigger_Refused_OpensNoQueue(t *testing.T) {
	rt := newRouted(t)
	if err := rt.command(t).Trigger(t.Context(), []string{"schedule", "weekly"}); err == nil {
		t.Fatal("Trigger() error = nil")
	}
	if len(rt.opens) != 0 {
		t.Errorf("opened %v, want nothing", rt.opens)
	}
}

// A refused Rerun opens no queue.
func TestRerun_NotFailed_OpensNoQueue(t *testing.T) {
	rt := newRouted(t)
	s := memstore.New[msg](itemCodec{})
	s.Put(job.Item[msg]{Message: msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"}, Service: service, Status: job.StatusRunning, Attempt: 1})
	rt.f.deps.Store = s
	err := rt.command(t).Rerun(t.Context(), "TENANT#t-1", "job-1")
	if want := "gobworker: job job-1 is running, not failed"; err == nil || err.Error() != want {
		t.Errorf("Rerun() error = %v, want %s", err, want)
	}
	if len(rt.opens) != 0 {
		t.Errorf("opened %v, want nothing", rt.opens)
	}
}

// Run opens no queue again that a Trigger before it already opened.
func TestRun_AfterTrigger_OpensEachQueueOnce(t *testing.T) {
	rt := newRouted(t)
	l := rt.command(t)
	if err := l.Trigger(t.Context(), []string{"schedule", "hourly"}); err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	if want := []string{"imports", "reports"}; !slices.Equal(rt.opens, want) {
		t.Errorf("opened %v, want %v", rt.opens, want)
	}
}
