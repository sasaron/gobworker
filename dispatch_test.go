package gobworker_test

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker"
	"github.com/sasaron/gobworker/memqueue"
	"github.com/sasaron/gobworker/memstore"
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
		rt.queues[n] = memqueue.New(memqueue.Options{Clock: rt.f.clock})
	}
	imports := gobworker.NewRegistry[msg](hourly)
	if err := imports.AddScheduledJobs("hourly", gobworker.ScheduledJobs[msg]{Kind: "report", Units: func(context.Context, time.Time) ([]gobworker.Unit[msg], error) {
		return []gobworker.Unit[msg]{{Key: "t-1", Message: msg{Tenant: "TENANT#t-1"}}}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	reports := gobworker.NewRegistry[msg]()
	if err := reports.AddJob("report", gobworker.Spec[msg]{Rerunnable: true, Handler: complete}); err != nil {
		t.Fatal(err)
	}
	rt.f.deps.Config = gobworker.Config[msg]{Queues: []gobworker.QueueConfig[msg]{
		{Name: "imports", Registries: []*gobworker.Registry[msg]{imports}},
		{Name: "reports", Registries: []*gobworker.Registry[msg]{reports}},
	}}
	rt.f.deps.OpenQueue = func(_ context.Context, name string) (gobworker.Queue, error) { return rt.queues[name], nil }
	return rt
}

// dispatcher is the default dispatcher on rt's configuration, recording the queues it opens.
func (rt *routed) dispatcher(t *testing.T) *gobworker.QueueDispatcher[msg] {
	t.Helper()
	d, err := gobworker.NewDispatcher(service, rt.f.deps.Config, schedOpts, codec{service: service}, func(_ context.Context, name string) (gobworker.Sender, error) {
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

func (rt *routed) trigger(t *testing.T, d gobworker.Dispatcher[msg]) {
	t.Helper()
	e := gobworker.TriggerEnv[msg]{
		Service: service, Periods: []gobworker.Period{hourly}, Options: schedOpts, RunCodec: runCodec{}, IDs: ids{},
		Store: rt.f.store.Store, Dispatcher: d, Clock: &clock{now: t0.Add(time.Minute)}, Logger: slog.New(slog.DiscardHandler),
	}
	if err := gobworker.Trigger(t.Context(), []string{"schedule", "hourly"}, e); err != nil {
		t.Fatal(err)
	}
}

// Trigger sends the trigger job to the queue whose registry holds the schedule.
func TestTrigger_QueueDispatcher_SendsToScheduleQueue(t *testing.T) {
	rt := newRouted(t)
	rt.trigger(t, rt.dispatcher(t))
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
		rt.trigger(t, rt.dispatcher(t))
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
	s.Put(gobworker.Item[msg]{Message: msg{ID: "job-1", Kind: "report", Tenant: "TENANT#t-1", Actor: "user-1"}, Service: service, Status: gobworker.StatusFailed, Attempt: 3})
	e := gobworker.RerunEnv[msg]{Service: service, Config: rt.f.deps.Config, RunCodec: runCodec{}, IDs: ids{}, Store: s, Dispatcher: rt.dispatcher(t), Logger: slog.New(slog.DiscardHandler)}
	if err := gobworker.Rerun(t.Context(), e, "TENANT#t-1", "job-1"); err != nil {
		t.Fatal(err)
	}
	if got := rt.kinds(t, "reports"); !slices.Equal(got, []string{"report"}) {
		t.Errorf("reports holds %v, want [report]", got)
	}
	if got := rt.kinds(t, "imports"); len(got) != 0 {
		t.Errorf("imports holds %v, want nothing", got)
	}
}

// outbox records the jobs it is given instead of sending them.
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
		rt.f.deps.Dispatcher = o
		rt.trigger(t, rt.dispatcher(t))
		runUntilIdle(t, rt.f.loop())
		want := []msg{{ID: ids{}.Scheduled(service, "report", "hourly", t0, "t-1"), Kind: "report", Tenant: "TENANT#t-1", Actor: "hourly"}}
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
	rt.f.deps.Config.Queues = rt.f.deps.Config.Queues[:1]
	_, err := gobworker.New(t.Context(), rt.f.deps)
	want := "gobworker: schedule hourly sends units of job kind report, which no queue handles"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A caller's dispatcher may take units of a kind no queue handles, as an outbox may route it elsewhere.
func TestNew_UnitKindOnNoQueueWithDepsDispatcher_Accepted(t *testing.T) {
	rt := newRouted(t)
	rt.f.deps.Config.Queues = rt.f.deps.Config.Queues[:1]
	rt.f.deps.Dispatcher = &outbox{}
	if _, err := gobworker.New(t.Context(), rt.f.deps); err != nil {
		t.Errorf("New() error = %v, want nil", err)
	}
}

// A job kind on one queue that is the trigger kind of a schedule on another has two destinations.
func TestNew_JobKindIsTriggerKindOfAnotherQueue_Rejected(t *testing.T) {
	rt := newRouted(t)
	clash := gobworker.NewRegistry[msg]()
	if err := clash.AddJob("schedule:hourly", gobworker.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	rt.f.deps.Config.Queues[1].Registries = append(rt.f.deps.Config.Queues[1].Registries, clash)
	_, err := gobworker.New(t.Context(), rt.f.deps)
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
	d, err := gobworker.NewDispatcher(service, newRouted(t).f.deps.Config, schedOpts, codec{service: service}, func(context.Context, string) (gobworker.Sender, error) {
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
	open := func(context.Context, string) (gobworker.Sender, error) { return nil, nil }
	for _, tc := range []struct {
		name    string
		service string
		codec   gobworker.Codec[msg]
		open    func(context.Context, string) (gobworker.Sender, error)
	}{
		{"no service", "", codec{service: service}, open},
		{"no codec", service, nil, open},
		{"no opener", service, codec{service: service}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := gobworker.NewDispatcher(tc.service, newRouted(t).f.deps.Config, schedOpts, tc.codec, tc.open)
			if want := "gobworker: missing dispatcher dependencies"; err == nil || err.Error() != want {
				t.Errorf("NewDispatcher() error = %v, want %s", err, want)
			}
		})
	}
}

// failingSender fails every send.
type failingSender struct{}

func (failingSender) Send(context.Context, []byte, time.Duration) error { return errBoom }

// A send that fails names the queue apart from a failed open.
func TestQueueDispatcher_SendFails_NamesTheQueue(t *testing.T) {
	d, err := gobworker.NewDispatcher(service, newRouted(t).f.deps.Config, schedOpts, codec{service: service}, func(context.Context, string) (gobworker.Sender, error) {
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
	d, err := gobworker.NewDispatcher(service, newRouted(t).f.deps.Config, schedOpts, codec{service: service}, func(context.Context, string) (gobworker.Sender, error) {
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
	d, err := gobworker.NewDispatcher(service, rt.f.deps.Config, schedOpts, codec{service: service}, func(_ context.Context, name string) (gobworker.Sender, error) {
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
		d, err := gobworker.NewDispatcher(service, rt.f.deps.Config, schedOpts, codec{service: service}, func(_ context.Context, name string) (gobworker.Sender, error) {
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
		d, err := gobworker.NewDispatcher(service, rt.f.deps.Config, schedOpts, codec{service: service}, func(_ context.Context, name string) (gobworker.Sender, error) {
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
	d, err := gobworker.NewDispatcher(service, rt.f.deps.Config, opts, codec{service: service}, func(_ context.Context, name string) (gobworker.Sender, error) {
		return rt.queues[name], nil
	})
	if err != nil {
		t.Fatal(err)
	}
	e := gobworker.TriggerEnv[msg]{
		Service: service, Periods: []gobworker.Period{hourly}, Options: opts, RunCodec: runCodec{}, IDs: ids{},
		Store: rt.f.store.Store, Dispatcher: d, Clock: &clock{now: t0.Add(time.Minute)}, Logger: slog.New(slog.DiscardHandler),
	}
	if err := gobworker.Trigger(t.Context(), []string{"schedule", "hourly"}, e); err != nil {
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
		rt.f.deps.OpenQueue = func(_ context.Context, name string) (gobworker.Queue, error) {
			opened = append(opened, name)
			return rt.queues[name], nil
		}
		rt.trigger(t, rt.dispatcher(t))
		runUntilIdle(t, rt.f.loop())
		if want := []string{"imports", "reports"}; !slices.Equal(opened, want) {
			t.Errorf("OpenQueue called for %v, want %v", opened, want)
		}
	})
}

// A unit kind that is only a trigger kind has no job handler, so New refuses it.
func TestNew_UnitKindIsTriggerKind_Rejected(t *testing.T) {
	rt := newRouted(t)
	units := gobworker.NewRegistry[msg](daily)
	if err := units.AddScheduledJobs("daily", gobworker.ScheduledJobs[msg]{Kind: "schedule:hourly", Units: func(context.Context, time.Time) ([]gobworker.Unit[msg], error) { return nil, nil }}); err != nil {
		t.Fatal(err)
	}
	rt.f.deps.Config.Queues[1].Registries = append(rt.f.deps.Config.Queues[1].Registries, units)
	_, err := gobworker.New(t.Context(), rt.f.deps)
	want := "gobworker: schedule daily sends units of job kind schedule:hourly, which no queue handles"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// A unit kind no queue handles is reported before any queue is opened.
func TestNew_UnitKindOnNoQueueAndOpenFails_UnitKindReported(t *testing.T) {
	rt := newRouted(t)
	rt.f.deps.Config.Queues = rt.f.deps.Config.Queues[:1]
	rt.f.deps.OpenQueue = func(context.Context, string) (gobworker.Queue, error) { return nil, errBoom }
	_, err := gobworker.New(t.Context(), rt.f.deps)
	want := "gobworker: schedule hourly sends units of job kind report, which no queue handles"
	if err == nil || err.Error() != want {
		t.Errorf("New() error = %v, want %s", err, want)
	}
}

// Rerun checks the configuration it is given before it reads the store.
func TestRerun_InvalidConfig_Rejected(t *testing.T) {
	rt := newRouted(t)
	cfg := rt.f.deps.Config
	cfg.Queues = append(cfg.Queues, gobworker.QueueConfig[msg]{Name: "reports", Registries: cfg.Queues[1].Registries})
	s := memstore.New[msg](itemCodec{})
	e := gobworker.RerunEnv[msg]{Service: service, Config: cfg, RunCodec: runCodec{}, IDs: ids{}, Store: s, Dispatcher: rt.dispatcher(t), Logger: slog.New(slog.DiscardHandler)}
	err := gobworker.Rerun(t.Context(), e, "TENANT#t-1", "job-1")
	if want := "gobworker: queue reports configured twice"; err == nil || err.Error() != want {
		t.Errorf("Rerun() error = %v, want %s", err, want)
	}
}

// Rerun without a configuration is missing a dependency.
func TestRerun_NoConfig_Rejected(t *testing.T) {
	rt := newRouted(t)
	e := gobworker.RerunEnv[msg]{Service: service, RunCodec: runCodec{}, IDs: ids{}, Store: memstore.New[msg](itemCodec{}), Dispatcher: rt.dispatcher(t)}
	err := gobworker.Rerun(t.Context(), e, "TENANT#t-1", "job-1")
	if want := "gobworker: missing rerun dependencies"; err == nil || err.Error() != want {
		t.Errorf("Rerun() error = %v, want %s", err, want)
	}
}
