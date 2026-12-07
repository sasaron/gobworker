package worker_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

// Only handled messages are deleted. A failure, a type with no subscriber and an unreadable body
// wait for redelivery.
func TestLoop_EventOutcomes_DeletesOnlyHandled(t *testing.T) {
	f := newFixture(t,
		eventBody(t, "item.created", "ok"),
		eventBody(t, "item.created", "fail"),
		eventBody(t, "item.unknown", "x"),
		`{"id":"e","type":"item.created","tenant":"TENANT#t-1","body":{"secret":"secret-value"}}`,
		`{"Type":"Notification","Message":"{}"}`,
		eventBody(t, "item.created", "panic"),
	)
	var got []string
	err := f.reg.Subscribe("item.created", func(_ context.Context, v any) (time.Duration, error) {
		e, s, err := itemName(v)
		if err != nil {
			return 0, err
		}
		if e.Tenant != "TENANT#t-1" {
			t.Errorf("tenant = %q", e.Tenant)
		}
		got = append(got, s)
		switch s {
		case "fail":
			return 0, errBoom
		case "panic":
			panic("boom")
		}
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	f.once(t.Context(), 6)
	if !slices.Equal(got, []string{"ok", "fail", "panic"}) {
		t.Errorf("subscriber got %v", got)
	}
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v, want [m-0]", got)
	}
	if strings.Contains(f.log.String(), "secret-value") {
		t.Errorf("an unread value was logged: %s", f.log.String())
	}
}

// A failure that waiting fixes sends the same body again with that delay, then deletes. The
// queue's maximum delay caps it.
func TestLoop_EventRequeueAfter_RequeuesWithClampedDelay(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.changed", "a"), eventBody(t, "item.changed", "b"))
	delays := map[string]time.Duration{"a": 30 * time.Second, "b": time.Hour}
	_ = f.reg.Subscribe("item.changed", func(_ context.Context, v any) (time.Duration, error) {
		_, s, _ := itemName(v)
		return delays[s], nil
	})

	f.once(t.Context(), 2)
	if got := f.requeued(); !slices.Equal(got, []time.Duration{30 * time.Second, 15 * time.Minute}) {
		t.Errorf("requeue delays = %v", got)
	}
	if got := f.deleted(); !slices.Equal(got, []string{"m-0", "m-1"}) {
		t.Errorf("deleted = %v", got)
	}
}

// A job message makes a running item, extends visibility to the lease, and runs the handler with
// the codec's context. A terminal item deletes the message.
func TestLoop_JobMessage_TakesAndRuns(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	var seen *worker.Task[msg]
	var tenant, actor string
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		seen = task
		tenant, actor = fromContext(ctx, "tenant"), fromContext(ctx, "actor")
		return complete(ctx, task)
	}})

	f.once(t.Context(), 1)
	if seen == nil || seen.Claim.Attempt != 1 || seen.Message.ID != "job-1" {
		t.Fatalf("task = %+v", seen)
	}
	if tenant != "TENANT#t-1" || actor != "user-1" {
		t.Errorf("context tenant = %q, actor = %q", tenant, actor)
	}
	it := f.store.item(m)
	if it.Status != worker.StatusSucceeded || it.Service != service || it.Result != "result-1" || it.Progress.Succeeded != 3 {
		t.Errorf("item = %+v", it)
	}
	if got := f.visibility("m-0"); got != worker.DefaultLease {
		t.Errorf("visibility = %v, want %v", got, worker.DefaultLease)
	}
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v", got)
	}
}

// A handler failure writes the reason and attempt, gives up the lease and requeues with a delay
// by the failure count. A panic is the same.
func TestLoop_HandlerFails_RequeuesWithBackoff(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m), jobBody(t, m))
	calls := 0
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
		calls++
		if calls == 2 {
			panic("boom")
		}
		return errBoom
	}})

	f.once(t.Context(), 1)
	it := f.store.item(m)
	if it.Status != worker.StatusRunning || it.Failures != 1 || it.FailureAttempt != 1 || it.FailureReason != errBoom.Error() || !it.LeaseUntil.Equal(t0) {
		t.Errorf("item after the first failure = %+v", it)
	}
	if got := f.requeued(); !slices.Equal(got, []time.Duration{time.Minute}) {
		t.Errorf("requeue delays = %v, want [1m]", got)
	}

	// The second copy retakes the expired lease. The attempt has a failure reason, so retaking doesn't count one.
	f.clock.set(t0.Add(time.Minute))
	f.once(t.Context(), 1)
	it = f.store.item(m)
	if it.Attempt != 2 || it.Failures != 2 || !strings.Contains(it.FailureReason, "panicked") {
		t.Fatalf("item after the second failure = %+v", it)
	}
	if got := f.requeued(); !slices.Equal(got, []time.Duration{time.Minute, 2 * time.Minute}) {
		t.Errorf("requeue delays = %v, want [1m 2m]", got)
	}
}

// A permanent error fails the item at once and deletes the message, also after finalizing.
func TestLoop_PermanentError_FailsAtOnce(t *testing.T) {
	for name, finalize := range map[string]bool{"running": false, "finalizing": true} {
		t.Run(name, func(t *testing.T) {
			m := message()
			f := newFixture(t, jobBody(t, m))
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
				if finalize {
					if err := task.Finalize(ctx); err != nil {
						return err
					}
				}
				return worker.Permanent(errBoom)
			}})

			f.once(t.Context(), 1)
			it := f.store.item(m)
			if it.Status != worker.StatusFailed || it.Failures != 1 || it.FailureReason != errBoom.Error() {
				t.Errorf("item = %+v", it)
			}
			if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) || len(f.requeued()) != 0 {
				t.Errorf("deleted = %v, requeued = %v", got, f.requeued())
			}
		})
	}
}

// The kind's limit and backoff apply. A temporary error after finalizing is requeued too.
func TestLoop_KindRetry_UsesKindLimitAndBackoff(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m), jobBody(t, m))
	_ = f.reg.AddJob("import", worker.Spec[msg]{MaxErrors: 2, Backoff: []time.Duration{10 * time.Second}, Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		if err := task.Finalize(ctx); err != nil {
			return err
		}
		return errBoom
	}})

	f.once(t.Context(), 1)
	if it := f.store.item(m); it.Status != worker.StatusFinalizing || it.Failures != 1 {
		t.Errorf("item after the first failure = %+v", it)
	}
	if got := f.requeued(); !slices.Equal(got, []time.Duration{10 * time.Second}) {
		t.Errorf("requeue delays = %v, want [10s]", got)
	}

	f.clock.set(t0.Add(time.Minute))
	f.once(t.Context(), 1)
	if it := f.store.item(m); it.Status != worker.StatusFailed || it.Attempt != 2 || it.Failures != 2 {
		t.Errorf("item at the limit = %+v", it)
	}
}

func TestLoop_FailuresAtLimit_FailsWithoutHandler(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	f.store.Put(worker.Item[msg]{Message: m, Status: worker.StatusRunning, LeaseUntil: t0.Add(-time.Second), Attempt: 3, Failures: worker.DefaultMaxErrors - 1})
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
		t.Error("handler called at the limit")
		return nil
	}})

	f.once(t.Context(), 1)
	if it := f.store.item(m); it.Status != worker.StatusFailed || it.Failures != worker.DefaultMaxErrors {
		t.Errorf("item = %+v", it)
	}
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v", got)
	}
	if log := f.log.String(); !strings.Contains(log, `msg="failures reached the limit"`) || !strings.Contains(log, "failures=5 partition=TENANT#t-1") {
		t.Errorf("log = %s, want the limit logged with the partition", f.log.String())
	}
}

// An existing item decides by status: terminal deletes; leased requeues by the rest of the lease,
// at least a second;
// canceling past the lease becomes canceled; running or finalizing past the lease is retaken.
func TestLoop_ExistingItem_ResolvedByStatus(t *testing.T) {
	for name, tc := range map[string]struct {
		item       worker.Item[msg]
		handled    bool
		status     worker.Status
		attempts   int
		failures   int
		deleted    bool
		requeued   bool
		requeueFor time.Duration
	}{
		"terminal":                  {item: worker.Item[msg]{Status: worker.StatusSucceeded, Attempt: 1}, status: worker.StatusSucceeded, attempts: 1, deleted: true},
		"leased":                    {item: worker.Item[msg]{Status: worker.StatusRunning, LeaseUntil: t0.Add(90 * time.Second), Attempt: 1}, status: worker.StatusRunning, attempts: 1, deleted: true, requeued: true, requeueFor: 90 * time.Second},
		"lease ends now":            {item: worker.Item[msg]{Status: worker.StatusRunning, LeaseUntil: t0, Attempt: 1}, status: worker.StatusRunning, attempts: 1, deleted: true, requeued: true, requeueFor: time.Second},
		"canceling past the lease":  {item: worker.Item[msg]{Status: worker.StatusCanceling, LeaseUntil: t0.Add(-time.Second), Attempt: 1}, status: worker.StatusCanceled, attempts: 1, deleted: true},
		"expired without release":   {item: worker.Item[msg]{Status: worker.StatusRunning, LeaseUntil: t0.Add(-time.Second), Attempt: 1}, handled: true, status: worker.StatusSucceeded, attempts: 2, failures: 1, deleted: true},
		"expired after release":     {item: worker.Item[msg]{Status: worker.StatusRunning, LeaseUntil: t0.Add(-time.Second), Attempt: 1, ReleasedAttempt: 1}, handled: true, status: worker.StatusSucceeded, attempts: 2, deleted: true},
		"finalizing past the lease": {item: worker.Item[msg]{Status: worker.StatusFinalizing, LeaseUntil: t0.Add(-time.Second), Attempt: 1}, handled: true, status: worker.StatusSucceeded, attempts: 2, failures: 1, deleted: true},
	} {
		t.Run(name, func(t *testing.T) {
			m := message()
			f := newFixture(t, jobBody(t, m))
			it := tc.item
			it.Message = m
			f.store.Put(it)
			handled := false
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
				handled = true
				if task.Claim.Attempt != tc.attempts {
					t.Errorf("attempt = %d, want %d", task.Claim.Attempt, tc.attempts)
				}
				return complete(ctx, task)
			}})

			f.once(t.Context(), 1)
			if handled != tc.handled {
				t.Errorf("handled = %v, want %v", handled, tc.handled)
			}
			got := f.store.item(m)
			if got.Status != tc.status || got.Attempt != tc.attempts || got.Failures != tc.failures {
				t.Errorf("item = status %s attempts %d failures %d", got.Status, got.Attempt, got.Failures)
			}
			if deleted := len(f.deleted()) == 1; deleted != tc.deleted {
				t.Errorf("deleted = %v, want %v", deleted, tc.deleted)
			}
			rq := f.requeued()
			if requeued := len(rq) == 1; requeued != tc.requeued || requeued && rq[0] != tc.requeueFor {
				t.Errorf("requeued = %v, want %v (%v)", rq, tc.requeued, tc.requeueFor)
			}
		})
	}
}

// An invalid job message (the sender's tenant differs from the job's) is logged and deleted. An
// unreadable one and a kind with no handler wait for redelivery.
func TestLoop_JobMessages_DiscardsInvalidKeepsUnreadable(t *testing.T) {
	m := message()
	var mismatch map[string]any
	if err := json.Unmarshal([]byte(jobBody(t, m)), &mismatch); err != nil {
		t.Fatal(err)
	}
	mismatch["tenant"] = "TENANT#t-2"
	mismatchBody, err := json.Marshal(mismatch)
	if err != nil {
		t.Fatal(err)
	}
	other := m
	other.Kind = "unknown"
	f := newFixture(t,
		string(mismatchBody),
		`{"id":"job-1","type":"reports.job","tenant":"TENANT#t-1","body":{"id":1}}`,
		jobBody(t, other),
	)
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
		t.Error("handler called")
		return nil
	}})

	f.once(t.Context(), 3)
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v, want [m-0]", got)
	}
	if f.store.calls != nil {
		t.Errorf("store calls = %v", f.store.calls)
	}
	if !strings.Contains(f.log.String(), "TENANT#t-2") {
		t.Errorf("the sender of the discarded message is not logged: %s", f.log.String())
	}
}

// Without protection, the stop signal closes Stopping. A released job doesn't count a failure and
// is requeued with no delay.
func TestLoop_StopSignal_ReleasesJob(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	ctx, cancel := context.WithCancel(t.Context())
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		cancel()
		select {
		case <-task.Stopping():
		case <-time.After(5 * time.Second):
			t.Error("no stop signal")
		}
		if ctx.Err() != nil {
			t.Error("the handler's context was canceled")
		}
		if _, err := task.Checkpoint(ctx, worker.Progress{Total: 10, Succeeded: 4}); err != nil {
			return err
		}
		return worker.ErrReleased
	}})

	f.once(ctx, 1)
	it := f.store.item(m)
	if it.Status != worker.StatusRunning || it.ReleasedAttempt != 1 || it.Failures != 0 || !it.LeaseUntil.Equal(t0) || it.Progress.Succeeded != 4 {
		t.Errorf("released item = %+v", it)
	}
	if got := f.requeued(); !slices.Equal(got, []time.Duration{0}) {
		t.Errorf("requeue delays = %v, want [0]", got)
	}
}

// A subscriber running at the stop signal keeps an uncanceled context, as a job handler does, and
// its message is deleted when it succeeds.
func TestLoop_StopSignal_SubscriberFinishes(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "ok"))
	ctx, cancel := context.WithCancel(t.Context())
	err := f.reg.Subscribe("item.created", func(sctx context.Context, _ any) (time.Duration, error) {
		cancel()
		if sctx.Err() != nil {
			t.Error("the subscriber's context was canceled")
		}
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	f.once(ctx, 1)
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v, want [m-0]", got)
	}
}

// A kind that needs protection sets it for the kind's period and removes it afterwards. The stop
// signal closes Stopping either way. A refused protection runs unprotected.
func TestLoop_Protection_SetForKindPeriod(t *testing.T) {
	for name, tc := range map[string]struct {
		refuse error
		calls  []string
	}{
		"set":     {nil, []string{"protect 2h0m0s", "unprotect"}},
		"refused": {errBoom, []string{"protect 2h0m0s"}},
	} {
		t.Run(name, func(t *testing.T) {
			m := message()
			f := newFixture(t, jobBody(t, m))
			p := &protector{refuse: tc.refuse}
			f.deps.Protector = p
			ctx, cancel := context.WithCancel(t.Context())
			stopped := false
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
				cancel()
				select {
				case <-task.Stopping():
					stopped = true
					return worker.ErrReleased
				case <-time.After(5 * time.Second):
				}
				return complete(ctx, task)
			}, Protect: 2 * time.Hour, Timeout: time.Hour})

			f.once(ctx, 1)
			if !stopped {
				t.Error("not released on the stop signal")
			}
			if got := p.list(); !slices.Equal(got, tc.calls) {
				t.Errorf("protector calls = %v, want %v", got, tc.calls)
			}
			if it := f.store.item(m); it.ReleasedAttempt != 1 || it.Failures != 0 {
				t.Errorf("released item = %+v", it)
			}
		})
	}
}

// The loop reads the item on each heartbeat: it extends visibility while the lease is extended,
// deletes on a terminal item, and stops extending when another worker took over or the lease
// expired without being extended.
func TestLoop_Heartbeat_FollowsTheItem(t *testing.T) {
	const hb = 10 * time.Millisecond
	for name, tc := range map[string]struct {
		change     func(*worker.Item[msg])
		release    bool
		deleted    []string
		visibility time.Duration
	}{
		"lease extended": {
			change: func(it *worker.Item[msg]) { it.LeaseUntil = t0.Add(4 * time.Minute) }, release: true,
			deleted: []string{"m-0"}, visibility: 4 * time.Minute,
		},
		"terminal": {
			change:  func(it *worker.Item[msg]) { it.Status = worker.StatusSucceeded },
			deleted: []string{"m-0"}, visibility: worker.DefaultLease,
		},
		"taken over": {
			change:     func(it *worker.Item[msg]) { it.Attempt = 2 },
			visibility: worker.DefaultLease,
		},
		"lease expired and not extended": {
			change:     func(it *worker.Item[msg]) { it.LeaseUntil = t0.Add(-time.Second) },
			visibility: worker.DefaultLease,
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := message()
				f := newFixtureWith(t, worker.Options{Heartbeat: hb}, nil, jobBody(t, m))
				p := &protector{}
				f.deps.Protector = p
				ticked := make(chan struct{})
				_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
					f.store.edit(m, tc.change)
					<-ticked
					if tc.release {
						return worker.ErrReleased
					}
					return nil
				}, Protect: 2 * time.Hour, Timeout: time.Hour})

				// Let the fake clock tick the heartbeat three times before the handler returns.
				go func() {
					<-time.After(3*hb + hb/2)
					close(ticked)
				}()
				f.once(t.Context(), 1)

				if got := f.deleted(); !slices.Equal(got, tc.deleted) {
					t.Errorf("deleted = %v, want %v", got, tc.deleted)
				}
				if got := f.visibility("m-0"); got != tc.visibility {
					t.Errorf("visibility = %v, want %v", got, tc.visibility)
				}
				if calls := p.list(); calls[len(calls)-1] != "unprotect" {
					t.Errorf("protector calls = %v", calls)
				}
			})
		})
	}
}

// An event routed by key prefix reaches its subscriber and is deleted when handled. A key with no
// subscriber and an event without its body wait for redelivery.
func TestLoop_PrefixEvent_RoutedByPrefix(t *testing.T) {
	partner := func(id, source string) string {
		return `{"id":"` + id + `","detailType":"item.created","source":"` + source + `","detail":{"payload":"1"}}`
	}
	f := newFixture(t,
		partner("e-1", "partner/shop/123/a"),
		partner("e-2", "partner/shop/123/a"),
		partner("e-3", "partner/pay/acct"),
		`{"id":"e-4","detailType":"d","source":"partner/shop/123/a"}`,
	)
	var got []string
	err := f.reg.SubscribePrefix("partner/shop/", func(_ context.Context, v any) (time.Duration, error) {
		e, _ := v.(event)
		got = append(got, e.ID)
		if e.Body["payload"] != "1" {
			t.Errorf("detail = %v", e.Body)
		}
		if e.ID == "e-2" {
			return 0, errBoom
		}
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	f.once(t.Context(), 4)
	if !slices.Equal(got, []string{"e-1", "e-2"}) {
		t.Errorf("subscriber got %v", got)
	}
	if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
		t.Errorf("deleted = %v, want [m-0]", got)
	}
	if got := f.visibility("m-1"); got != 30*time.Second {
		t.Errorf("visibility of the failed event = %v, want 30s", got)
	}
	if got := f.visibility("m-2"); got != receiveVisibility {
		t.Errorf("visibility of the event with no subscriber = %v, want it unchanged", got)
	}
}

// Limits come from the queue: a lease longer than its visibility or a backoff longer than its delay is rejected.
func TestRun_SpecBeyondQueueLimits_Rejected(t *testing.T) {
	for name, spec := range map[string]worker.Spec[msg]{
		"lease":   {Lease: 13 * time.Hour, Timeout: 24 * time.Hour},
		"backoff": {Backoff: []time.Duration{16 * time.Minute}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			spec.Handler = complete
			if err := f.reg.AddJob("import", spec); err != nil {
				t.Fatal(err)
			}
			if _, err := build(t.Context(), f.deps); err == nil {
				t.Error("Run() error = nil, want a limit error")
			}
		})
	}
}

// A limit error names the queue whose limit the job kind passes.
func TestRun_LeaseBeyondQueueVisibility_ErrorNamesQueue(t *testing.T) {
	f := newFixture(t)
	if err := f.reg.AddJob("import", worker.Spec[msg]{Handler: complete, Lease: 13 * time.Hour, Timeout: 24 * time.Hour}); err != nil {
		t.Fatal(err)
	}
	_, err := build(t.Context(), f.deps)
	want := "gobworker: queue jobs: job kind import: lease 13h0m0s is longer than the queue's maximum visibility 12h0m0s"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}

// A loop without periods needs no RunCodec, so a codec for jobs and events alone is enough.
func TestNew_NoPeriodsNoRunCodec_Builds(t *testing.T) {
	f := newFixture(t)
	f.deps.RunCodec = nil
	if err := f.reg.AddJob("import", worker.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	if _, err := build(t.Context(), f.deps); err != nil {
		t.Errorf("New() error = %v, want nil", err)
	}
}

// A listed period needs a RunCodec to read the scheduled time back from its trigger job.
func TestRun_PeriodWithoutRunCodec_Rejected(t *testing.T) {
	f := newFixtureWith(t, worker.Options{}, []worker.Period{{Name: "hourly", Every: time.Hour}})
	f.deps.RunCodec = nil
	if err := f.reg.AddScheduledFunc("hourly", 0, func(context.Context, time.Time) error { return nil }); err != nil {
		t.Fatal(err)
	}
	_, err := build(t.Context(), f.deps)
	if err == nil || err.Error() != "gobworker: scheduled tasks need a RunCodec" {
		t.Errorf("Run() error = %v, want gobworker: scheduled tasks need a RunCodec", err)
	}
}

// A long scheduled task needs a RunCodec too: its trigger job carries the scheduled time.
func TestRun_ScheduledJobsWithoutRunCodec_Rejected(t *testing.T) {
	f := newFixtureWith(t, worker.Options{}, []worker.Period{{Name: "hourly", Every: time.Hour}})
	f.deps.RunCodec = nil
	if err := f.reg.AddScheduledJobs("hourly", "import", func(context.Context, time.Time) ([]worker.Unit[msg], error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if err := f.reg.AddJob("import", worker.Spec[msg]{Handler: complete}); err != nil {
		t.Fatal(err)
	}
	_, err := build(t.Context(), f.deps)
	if err == nil || err.Error() != "gobworker: scheduled tasks need a RunCodec" {
		t.Errorf("Run() error = %v, want gobworker: scheduled tasks need a RunCodec", err)
	}
}

// Run handles messages until its context is canceled, then returns nil.
func TestLoop_Run_HandlesUntilCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	f := newFixture(t, eventBody(t, "item.created", "a"), eventBody(t, "item.created", "b"))
	var seen []string
	_ = f.reg.Subscribe("item.created", func(_ context.Context, v any) (time.Duration, error) {
		_, s, _ := itemName(v)
		seen = append(seen, s)
		if len(seen) == 2 {
			cancel()
		}
		return 0, nil
	})

	if err := f.loop().Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if !slices.Equal(seen, []string{"a", "b"}) || len(f.deleted()) != 2 {
		t.Errorf("seen = %v, deleted = %v", seen, f.deleted())
	}
}

// A subscriber failure extends visibility by the receive count. An unreadable record and a type
// with no subscriber leave it as is.
func TestLoop_EventFails_ExtendsVisibilityByReceiveCount(t *testing.T) {
	f := newFixture(t,
		eventBody(t, "item.created", "fail"),
		eventBody(t, "item.created", "fail"),
		eventBody(t, "item.created", "fail"),
		`{"Type":"Notification","Message":"{}"}`,
		eventBody(t, "item.unknown", "x"),
	)
	f.queue.counts["m-1"] = 3
	f.queue.counts["m-2"] = 10
	_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) {
		return 0, errBoom
	})

	f.once(t.Context(), 5)
	for id, want := range map[string]time.Duration{
		"m-0": 30 * time.Second, "m-1": 2 * time.Minute, "m-2": 15 * time.Minute, "m-3": receiveVisibility, "m-4": receiveVisibility,
	} {
		if got := f.visibility(id); got != want {
			t.Errorf("visibility of %s = %v, want %v", id, got, want)
		}
	}
	if got := f.deleted(); len(got) != 0 {
		t.Errorf("deleted = %v", got)
	}
}

// A store failure at any step extends visibility by the receive count: 60s on the second receive.
func TestLoop_StoreFails_ExtendsVisibility(t *testing.T) {
	expired := t0.Add(-time.Second)
	for name, tc := range map[string]struct {
		item    *worker.Item[msg]
		fail    string
		handler func(ctx context.Context, t *worker.Task[msg]) error
	}{
		"can't take":                     {fail: "take"},
		"can't read the item":            {item: &worker.Item[msg]{Status: worker.StatusRunning, LeaseUntil: t0.Add(time.Minute), Attempt: 1}, fail: "get"},
		"can't retake":                   {item: &worker.Item[msg]{Status: worker.StatusRunning, LeaseUntil: expired, Attempt: 1}, fail: "retake"},
		"can't finish the cancellation":  {item: &worker.Item[msg]{Status: worker.StatusCanceling, LeaseUntil: expired, Attempt: 1}, fail: "cancelExpired"},
		"can't write the release":        {fail: "release", handler: func(context.Context, *worker.Task[msg]) error { return worker.ErrReleased }},
		"can't write the failure":        {fail: "fail", handler: func(context.Context, *worker.Task[msg]) error { return errBoom }},
		"can't read the item at the end": {fail: "get", handler: complete},
	} {
		t.Run(name, func(t *testing.T) {
			m := message()
			f := newFixture(t, jobBody(t, m))
			f.queue.counts["m-0"] = 2
			if tc.item != nil {
				it := *tc.item
				it.Message = m
				f.store.Put(it)
			}
			f.store.fail[tc.fail] = errBoom
			h := tc.handler
			if h == nil {
				h = complete
			}
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: h})

			f.once(t.Context(), 1)
			if got := f.visibility("m-0"); got != time.Minute {
				t.Errorf("visibility = %v, want 1m0s", got)
			}
			if got := f.deleted(); len(got) != 0 || len(f.requeued()) != 0 {
				t.Errorf("deleted = %v, requeued = %v", got, f.requeued())
			}
		})
	}
}

// hung is a protector whose chosen call returns only when its context ends.
type hung struct {
	protector
	op string
}

func (h *hung) Protect(ctx context.Context, d time.Duration) error {
	if h.op == "protect" {
		<-ctx.Done()
		return ctx.Err()
	}
	return h.protector.Protect(ctx, d)
}

func (h *hung) Unprotect(ctx context.Context) error {
	if h.op == "unprotect" {
		<-ctx.Done()
		return ctx.Err()
	}
	return h.protector.Unprotect(ctx)
}

// The handler's context has no deadline, so the loop bounds the protector's calls itself.
func TestLoop_ProtectHangs_EndsAtCallTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixtureWith(t, worker.Options{CallTimeout: 3 * time.Second}, nil, jobBody(t, message()))
		f.deps.Protector = &hung{op: "protect"}
		_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete, Protect: 2 * time.Hour, Timeout: time.Hour})

		start := time.Now()
		f.once(t.Context(), 1)
		if got := time.Since(start); got != 3*time.Second {
			t.Errorf("Once() took %v, want 3s", got)
		}
		if log := f.log.String(); !strings.Contains(log, `msg="can't set task protection; running unprotected"`) {
			t.Errorf("log = %s", log)
		}
		if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
			t.Errorf("deleted = %v, want [m-0]", got)
		}
	})
}

func TestLoop_UnprotectHangs_EndsAtCallTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixtureWith(t, worker.Options{CallTimeout: 3 * time.Second}, nil, jobBody(t, message()))
		f.deps.Protector = &hung{op: "unprotect"}
		_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete, Protect: 2 * time.Hour, Timeout: time.Hour})

		start := time.Now()
		f.once(t.Context(), 1)
		if got := time.Since(start); got != 3*time.Second {
			t.Errorf("Once() took %v, want 3s", got)
		}
		if log := f.log.String(); !strings.Contains(log, `msg="can't remove task protection; retrying later"`) {
			t.Errorf("log = %s", log)
		}
	})
}

// Messages that failed together would otherwise come back together.
func TestLoop_RetryWithLowestRand_VisibilityTenPercentShorter(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "fail"))
	f.deps.Rand = func() float64 { return 0 }
	_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { return 0, errBoom })

	f.once(t.Context(), 1)
	if got := f.visibility("m-0"); got != 27*time.Second {
		t.Errorf("visibility = %v, want 27s", got)
	}
}

// Run checks RedeliveryMax against the queue's maximum visibility, so the jitter must not pass it.
func TestLoop_RetryJitterAboveRedeliveryMax_Capped(t *testing.T) {
	f := newFixture(t, eventBody(t, "item.created", "fail"))
	f.deps.Rand = func() float64 { return 0.99 }
	f.queue.counts["m-0"] = 10
	_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { return 0, errBoom })

	f.once(t.Context(), 1)
	if got := f.visibility("m-0"); got != 15*time.Minute {
		t.Errorf("visibility = %v, want 15m0s", got)
	}
}
