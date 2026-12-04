package gobworker_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker"
)

func noop(context.Context, *gobworker.Task[msg]) error { return nil }

func TestSpec_Validate(t *testing.T) {
	for name, tc := range map[string]struct {
		spec gobworker.Spec[msg]
		ok   bool
	}{
		"unprotected":                  {gobworker.Spec[msg]{Handler: noop}, true},
		"no handler":                   {gobworker.Spec[msg]{}, false},
		"protect at timeout":           {gobworker.Spec[msg]{Handler: noop, Protect: 6 * time.Hour, Timeout: 6 * time.Hour}, true},
		"protect below timeout":        {gobworker.Spec[msg]{Handler: noop, Protect: time.Hour, Timeout: 6 * time.Hour}, false},
		"protect with shorter timeout": {gobworker.Spec[msg]{Handler: noop, Protect: time.Hour, Timeout: 30 * time.Minute}, true},
		"negative protect":             {gobworker.Spec[msg]{Handler: noop, Protect: -time.Minute}, false},
		"negative lease":               {gobworker.Spec[msg]{Handler: noop, Lease: -time.Minute}, false},
		"negative timeout":             {gobworker.Spec[msg]{Handler: noop, Timeout: -time.Minute}, false},
		"negative max errors":          {gobworker.Spec[msg]{Handler: noop, MaxErrors: -1}, false},
		"negative backoff":             {gobworker.Spec[msg]{Handler: noop, Backoff: []time.Duration{-time.Second}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			if err := tc.spec.Validate(); (err == nil) != tc.ok {
				t.Errorf("Validate() error = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

// New fills zero fields of a kind from Deps.Options.
func TestNew_FillsSpecFromOptions(t *testing.T) {
	m := message()
	f := newFixtureWith(t, gobworker.Options{Lease: 20 * time.Minute, Backoff: []time.Duration{7 * time.Second}}, nil, jobBody(t, m))
	_ = f.reg.AddJob("import", gobworker.Spec[msg]{Handler: func(context.Context, *gobworker.Task[msg]) error { return errBoom }})

	f.once(t.Context(), 1)
	if got := f.visibility("m-0"); got != 20*time.Minute {
		t.Errorf("visibility = %v, want the options' lease 20m", got)
	}
	if got := f.requeued(); !slices.Equal(got, []time.Duration{7 * time.Second}) {
		t.Errorf("requeue delays = %v, want the options' backoff [7s]", got)
	}
}

type stepRecorder struct {
	progress []gobworker.Progress
	status   gobworker.Status
	canceled int
}

func (r *stepRecorder) Checkpoint(_ context.Context, _ gobworker.Claim, p gobworker.Progress, _ time.Duration, _ time.Time) (gobworker.Status, error) {
	r.progress = append(r.progress, p)
	return r.status, nil
}

func (r *stepRecorder) Finalize(context.Context, gobworker.Claim, time.Duration, time.Time) error {
	return nil
}

func (r *stepRecorder) Finish(context.Context, gobworker.Claim, string, time.Time) error {
	return nil
}

func (r *stepRecorder) MarkCanceled(context.Context, gobworker.Claim, time.Time) error {
	r.canceled++
	return nil
}

type epoch struct{}

func (epoch) Now() time.Time { return time.Unix(0, 0) }

func TestTask_Step(t *testing.T) {
	progress := func(context.Context) (gobworker.Progress, error) {
		return gobworker.Progress{Total: 2, Succeeded: 1}, nil
	}
	newTask := func(r gobworker.Recorder, stop chan struct{}) *gobworker.Task[msg] {
		return gobworker.NewTask(gobworker.Item[msg]{}, gobworker.DefaultLease, r, stop, epoch{})
	}
	t.Run("writes progress after the step", func(t *testing.T) {
		r := &stepRecorder{status: gobworker.StatusRunning}
		canceled, err := newTask(r, make(chan struct{})).Step(t.Context(), progress)
		if err != nil || canceled {
			t.Fatalf("Step() = %v, %v", canceled, err)
		}
		if !slices.Equal(r.progress, []gobworker.Progress{{Total: 2, Succeeded: 1}}) {
			t.Errorf("progress = %v", r.progress)
		}
	})
	t.Run("releases without the step after the stop signal", func(t *testing.T) {
		stop := make(chan struct{})
		close(stop)
		called := false
		r := &stepRecorder{status: gobworker.StatusRunning}
		_, err := newTask(r, stop).Step(t.Context(), func(context.Context) (gobworker.Progress, error) {
			called = true
			return gobworker.Progress{}, nil
		})
		if !errors.Is(err, gobworker.ErrReleased) || called || len(r.progress) != 0 {
			t.Errorf("Step() error = %v, called = %v, progress = %v, want ErrReleased without the step", err, called, r.progress)
		}
	})
	t.Run("returns a step error without progress", func(t *testing.T) {
		boom := errors.New("boom")
		r := &stepRecorder{status: gobworker.StatusRunning}
		_, err := newTask(r, make(chan struct{})).Step(t.Context(), func(context.Context) (gobworker.Progress, error) {
			return gobworker.Progress{Total: 1}, boom
		})
		if !errors.Is(err, boom) || len(r.progress) != 0 {
			t.Errorf("Step() error = %v, progress = %v, want boom without progress", err, r.progress)
		}
	})
	t.Run("marks canceled while canceling", func(t *testing.T) {
		r := &stepRecorder{status: gobworker.StatusCanceling}
		canceled, err := newTask(r, make(chan struct{})).Step(t.Context(), progress)
		if err != nil || !canceled || r.canceled != 1 {
			t.Errorf("Step() = %v, %v, MarkCanceled calls = %d, want canceled once", canceled, err, r.canceled)
		}
	})
}

func parallelTask(stop <-chan struct{}) *gobworker.Task[msg] {
	return gobworker.NewTask(gobworker.Item[msg]{}, gobworker.DefaultLease, nil, stop, nil)
}

// Each unit sleeps on the bubble's clock, so all units that Parallel lets start run at once and the
// peak is exactly the limit.
func TestParallel_RunsAllWithinLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var running, peak atomic.Int32
		var finished []int
		err := gobworker.Parallel(t.Context(), parallelTask(make(chan struct{})), 3, 20, func(_ context.Context, _ int) error {
			n := running.Add(1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			time.Sleep(time.Second)
			running.Add(-1)
			return nil
		}, func(_ context.Context, n int) error {
			finished = append(finished, n)
			return nil
		})
		if err != nil {
			t.Fatalf("Parallel() error = %v", err)
		}
		if len(finished) != 20 || finished[19] != 20 {
			t.Errorf("done = %v, want 20 calls ending at 20", finished)
		}
		if peak.Load() != 3 {
			t.Errorf("peak concurrency = %d, want 3", peak.Load())
		}
	})
}

func TestParallel_StopSignal_Releases(t *testing.T) {
	stop := make(chan struct{})
	var started atomic.Int32
	err := gobworker.Parallel(t.Context(), parallelTask(stop), 1, 10, func(_ context.Context, i int) error {
		started.Add(1)
		if i == 1 {
			close(stop)
		}
		return nil
	}, func(context.Context, int) error { return nil })
	if !errors.Is(err, gobworker.ErrReleased) {
		t.Fatalf("Parallel() error = %v, want ErrReleased", err)
	}
	if started.Load() != 2 {
		t.Errorf("started %d, want 2 up to the signal", started.Load())
	}
}
