package worker_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

// resending sends each finalize, finish, cancellation and failure twice and returns the second
// answer, as the AWS SDK does when the first one is lost.
type resending struct{ *store }

func (s *resending) Finalize(ctx context.Context, c worker.Claim, lease time.Duration, now time.Time) error {
	_ = s.store.Finalize(ctx, c, lease, now)
	return s.store.Finalize(ctx, c, lease, now)
}

func (s *resending) Finish(ctx context.Context, c worker.Claim, result string, now time.Time) error {
	_ = s.store.Finish(ctx, c, result, now)
	return s.store.Finish(ctx, c, result, now)
}

func (s *resending) MarkCanceled(ctx context.Context, c worker.Claim, now time.Time) error {
	_ = s.store.MarkCanceled(ctx, c, now)
	return s.store.MarkCanceled(ctx, c, now)
}

func (s *resending) Fail(ctx context.Context, c worker.Claim, reason string, permanent bool, maxErrors int, now time.Time) (worker.Item[msg], error) {
	_, _ = s.store.Fail(ctx, c, reason, permanent, maxErrors, now)
	return s.store.Fail(ctx, c, reason, permanent, maxErrors, now)
}

func TestLoop_WritesSentTwice_JobEndsOnceAndIsRecorded(t *testing.T) {
	for name, tc := range map[string]struct {
		handler  func(f *fixture) func(context.Context, *worker.Task[msg]) error
		status   string
		failures int
	}{
		"succeeded": {
			handler: func(*fixture) func(context.Context, *worker.Task[msg]) error { return complete },
			status:  "succeeded",
		},
		"canceled": {
			handler: func(f *fixture) func(context.Context, *worker.Task[msg]) error {
				return func(ctx context.Context, task *worker.Task[msg]) error {
					f.store.edit(task.Message, func(it *worker.Item[msg]) { it.Status = worker.StatusCanceling })
					return task.MarkCanceled(ctx)
				}
			},
			status: "canceled",
		},
		"failed": {
			handler: func(*fixture) func(context.Context, *worker.Task[msg]) error {
				return func(context.Context, *worker.Task[msg]) error { return worker.Permanent(errBoom) }
			},
			status: "failed", failures: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			reader := readMetrics(t)
			m := message()
			f := observed(t, worker.Options{}, jobBody(t, m))
			f.deps.Store = &resending{f.store}
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: tc.handler(f)})

			f.once(t.Context(), 1)
			if it := f.store.item(m); string(it.Status) != tc.status || it.Failures != tc.failures {
				t.Errorf("item = %s with %d failures, want %s with %d", it.Status, it.Failures, tc.status, tc.failures)
			}
			if got := f.deleted(); !slices.Equal(got, []string{"m-0"}) {
				t.Errorf("deleted = %v, want [m-0]", got)
			}
			if got := histogram(t, reader, "acme.job.duration"); len(got) != 1 {
				t.Errorf("job durations = %v, want one", got)
			}
		})
	}
}

// stopping cancels the loop's context while a take is written, and honors a canceled context.
type stopping struct {
	*store
	stop context.CancelFunc
}

func (s *stopping) Take(ctx context.Context, svc string, m msg, lease time.Duration, now time.Time) (worker.Item[msg], error) {
	it, err := s.store.Take(ctx, svc, m, lease, now)
	s.stop()
	if ctx.Err() != nil {
		return worker.Item[msg]{}, ctx.Err()
	}
	return it, err
}

func TestLoop_StopSignalDuringTake_ReleasesWithoutTheHandler(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	ctx, cancel := context.WithCancel(t.Context())
	f.deps.Store = &stopping{store: f.store, stop: cancel}
	called := false
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		called = true
		return complete(ctx, task)
	}})

	f.once(ctx, 1)
	if it := f.store.item(m); called || it.ReleasedAttempt != 1 || it.Failures != 0 {
		t.Errorf("handler called = %v, item = %+v, want attempt 1 released without the handler", called, it)
	}
	if got := f.requeued(); !slices.Equal(got, []time.Duration{0}) {
		t.Errorf("requeue delays = %v, want [0]", got)
	}
}

func TestLoop_ReleasedAfterFinalize_CountsNoFailure(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		if err := task.Finalize(ctx); err != nil {
			return err
		}
		return worker.ErrReleased
	}})

	f.once(t.Context(), 1)
	if it := f.store.item(m); it.ReleasedAttempt != 1 || it.Failures != 0 {
		t.Errorf("item = %+v, want attempt 1 released without a failure", it)
	}
	if got := f.requeued(); !slices.Equal(got, []time.Duration{0}) {
		t.Errorf("requeue delays = %v, want [0]", got)
	}
}

func TestLoop_LeaseRenewedAfterItRanOut_ProtectsAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const hb = 10 * time.Millisecond
		m := message()
		f := newFixtureWith(t, worker.Options{Heartbeat: hb}, nil, jobBody(t, m))
		p := &protector{}
		f.deps.Protector = p
		_ = f.reg.AddJob("import", worker.Spec[msg]{Protect: 2 * time.Hour, Timeout: time.Hour, Handler: func(ctx context.Context, task *worker.Task[msg]) error {
			f.clock.set(t0.Add(6 * time.Minute))
			time.Sleep(hb + hb/2)
			if _, err := task.Checkpoint(ctx, worker.Progress{}); err != nil {
				return err
			}
			time.Sleep(hb)
			return worker.ErrReleased
		}})

		f.once(t.Context(), 1)
		if got, want := p.list(), []string{"protect 2h0m0s", "unprotect", "protect 1h54m0s", "unprotect"}; !slices.Equal(got, want) {
			t.Errorf("protector calls = %v, want %v", got, want)
		}
		if got := f.visibility("m-0"); got != worker.DefaultLease {
			t.Errorf("visibility = %v, want the renewed lease 5m", got)
		}
	})
}

// lostUnprotect removes the protection but answers with an error.
type lostUnprotect struct{ protector }

func (p *lostUnprotect) Unprotect(ctx context.Context) error {
	_ = p.protector.Unprotect(ctx)
	return errBoom
}

func TestLoop_JobAfterAFailedUnprotect_ProtectsAgain(t *testing.T) {
	first, second := message(), message()
	second.ID, second.Kind = "job-2", "short"
	f := newFixture(t, jobBody(t, first), jobBody(t, second))
	p := &lostUnprotect{}
	f.deps.Protector = p
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete, Protect: 2 * time.Hour, Timeout: time.Hour})
	_ = f.reg.AddJob("short", worker.Spec[msg]{Handler: complete, Protect: time.Hour, Timeout: time.Hour})

	f.once(t.Context(), 2)
	if got, want := p.list(), []string{"protect 2h0m0s", "unprotect", "unprotect", "protect 1h0m0s", "unprotect"}; !slices.Equal(got, want) {
		t.Errorf("protector calls = %v, want %v", got, want)
	}
}

func TestLoop_AnotherWorkerFailedTheJobAtTheLimit_NoJobDuration(t *testing.T) {
	reader := readMetrics(t)
	m := message()
	f := observed(t, worker.Options{}, jobBody(t, m))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
		f.store.edit(m, func(it *worker.Item[msg]) { it.Status = worker.StatusFailed })
		return nil
	}})

	f.once(t.Context(), 1)
	if got := histogram(t, reader, "acme.job.duration"); len(got) != 0 {
		t.Errorf("job durations = %v, want none", got)
	}
}

// cancelAfterLease ends the job as another worker does when the lease of a canceling job ran out.
func cancelAfterLease(ctx context.Context, f *fixture, task *worker.Task[msg]) error {
	f.store.edit(task.Message, func(it *worker.Item[msg]) { it.Status = worker.StatusCanceling })
	f.clock.set(t0.Add(6 * time.Minute))
	return f.store.CancelExpired(ctx, task.Claim, f.clock.Now())
}

func TestLoop_AnotherWorkerCanceledTheJobAfterItsLease_NoJobDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const hb = 10 * time.Millisecond
		reader := readMetrics(t)
		m := message()
		f := observed(t, worker.Options{Heartbeat: hb}, jobBody(t, m))
		_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
			if err := cancelAfterLease(ctx, f, task); err != nil {
				return err
			}
			time.Sleep(hb + hb/2)
			return nil
		}})

		f.once(t.Context(), 1)
		if got := histogram(t, reader, "acme.job.duration"); len(got) != 0 {
			t.Errorf("job durations = %v, want none", got)
		}
	})
}

func TestTask_MarkCanceledAfterAnotherWorkerDid_Conflicts(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	var got error
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		if err := cancelAfterLease(ctx, f, task); err != nil {
			return err
		}
		got = task.MarkCanceled(ctx)
		return got
	}})

	f.once(t.Context(), 1)
	if !errors.Is(got, worker.ErrConflict) {
		t.Errorf("MarkCanceled() error = %v, want ErrConflict", got)
	}
}

func TestTask_StateWrittenByANewerAttempt_Conflicts(t *testing.T) {
	for name, tc := range map[string]struct {
		status worker.Status
		write  func(context.Context, *worker.Task[msg]) error
	}{
		"finalizing": {worker.StatusFinalizing, func(ctx context.Context, task *worker.Task[msg]) error { return task.Finalize(ctx) }},
		"succeeded":  {worker.StatusSucceeded, func(ctx context.Context, task *worker.Task[msg]) error { return task.Finish(ctx, "") }},
		"canceled":   {worker.StatusCanceled, func(ctx context.Context, task *worker.Task[msg]) error { return task.MarkCanceled(ctx) }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			old := worker.Item[msg]{Message: message(), Status: worker.StatusRunning, Attempt: 1}
			newer := old
			newer.Status, newer.Attempt = tc.status, 2
			f.store.Put(newer)
			task := worker.NewTask(old, f.deps.Store, nil, worker.DefaultLease, f.clock.Now)
			if err := tc.write(t.Context(), task); !errors.Is(err, worker.ErrConflict) {
				t.Errorf("error = %v, want ErrConflict", err)
			}
		})
	}
}

func TestTask_FinishedWithAnotherResult_Conflicts(t *testing.T) {
	f := newFixture(t)
	it := worker.Item[msg]{Message: message(), Status: worker.StatusSucceeded, Attempt: 1, Result: "result-1"}
	f.store.Put(it)
	task := worker.NewTask(it, f.deps.Store, nil, worker.DefaultLease, f.clock.Now)
	if err := task.Finish(t.Context(), "result-2"); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("Finish() error = %v, want ErrConflict", err)
	}
}

func TestLoop_TakeoverLostToAnotherWorker_ErrorIsTakenOver(t *testing.T) {
	sr := recordSpans(t)
	m := message()
	f := observed(t, worker.Options{}, jobBody(t, m))
	f.store.Put(worker.Item[msg]{Message: m, Status: worker.StatusRunning, LeaseUntil: t0.Add(-time.Second), Attempt: 1})
	f.store.fail["retake"] = worker.ErrConflict
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete})

	f.once(t.Context(), 1)
	if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.error")); !slices.Equal(got, []string{"taken_over"}) {
		t.Errorf("errors = %v, want [taken_over]", got)
	}
}

func panickingUnit(context.Context, int) error { panic("unit") }

func TestLoop_PanicInParallel_FailsTheJob(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		return task.Parallel(ctx, 2, 3, panickingUnit, func(context.Context, int) error { return nil })
	}})

	f.once(t.Context(), 1)
	if it := f.store.item(m); it.Failures != 1 || it.FailureReason != "gobworker: panicked (string)" {
		t.Errorf("item = %+v, want one failure from the panic", it)
	}
	if log := f.log.String(); !strings.Contains(log, "panickingUnit") {
		t.Errorf("log has no stack of the unit: %s", log)
	}
}

func TestLoop_PanicInNestedParallel_KeepsTheCause(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	none := func(context.Context, int) error { return nil }
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		return task.Parallel(ctx, 1, 1, func(ctx context.Context, _ int) error {
			return task.Parallel(ctx, 1, 1, panickingUnit, none)
		}, none)
	}})

	f.once(t.Context(), 1)
	if it := f.store.item(m); it.FailureReason != "gobworker: panicked (string)" {
		t.Errorf("failure reason = %q, want the panic of the inner unit", it.FailureReason)
	}
	if log := f.log.String(); !strings.Contains(log, "panickingUnit") {
		t.Errorf("log has no stack of the inner unit: %s", log)
	}
}

func TestLoop_PanicInDoneOfParallel_FailsTheJob(t *testing.T) {
	m := message()
	f := newFixture(t, jobBody(t, m))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
		return task.Parallel(ctx, 1, 1, func(context.Context, int) error { return nil }, panickingUnit)
	}})

	f.once(t.Context(), 1)
	if it := f.store.item(m); it.FailureReason != "gobworker: panicked (string)" {
		t.Errorf("failure reason = %q, want the panic of done", it.FailureReason)
	}
}

func TestTask_ParallelLimitZero_Rejected(t *testing.T) {
	err := parallelTask(nil).Parallel(t.Context(), 0, 1, panickingUnit, nil)
	if err == nil || err.Error() != "gobworker: parallel limit 0 is below 1" {
		t.Errorf("Parallel() error = %v", err)
	}
}
