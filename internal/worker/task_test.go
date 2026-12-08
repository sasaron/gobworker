package worker_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasaron/gobworker/internal/memstore"
	"github.com/sasaron/gobworker/internal/worker"
)

func noop(context.Context, *worker.Task[msg]) error { return nil }

// AddJob refuses a Spec that fails its checks.
func TestRegistry_AddJob_ChecksSpec(t *testing.T) {
	for name, tc := range map[string]struct {
		spec worker.Spec[msg]
		ok   bool
	}{
		"unprotected":                  {worker.Spec[msg]{Handler: noop}, true},
		"no handler":                   {worker.Spec[msg]{}, false},
		"protect at timeout":           {worker.Spec[msg]{Handler: noop, Protect: 6 * time.Hour, Timeout: 6 * time.Hour}, true},
		"protect below timeout":        {worker.Spec[msg]{Handler: noop, Protect: time.Hour, Timeout: 6 * time.Hour}, false},
		"protect with shorter timeout": {worker.Spec[msg]{Handler: noop, Protect: time.Hour, Timeout: 30 * time.Minute}, true},
		"negative protect":             {worker.Spec[msg]{Handler: noop, Protect: -time.Minute}, false},
		"negative lease":               {worker.Spec[msg]{Handler: noop, Lease: -time.Minute}, false},
		"negative timeout":             {worker.Spec[msg]{Handler: noop, Timeout: -time.Minute}, false},
		"negative max errors":          {worker.Spec[msg]{Handler: noop, MaxErrors: -1}, false},
		"negative backoff":             {worker.Spec[msg]{Handler: noop, Backoff: []time.Duration{-time.Second}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			if err := worker.NewRegistry[msg]().AddJob("import", tc.spec); (err == nil) != tc.ok {
				t.Errorf("AddJob() error = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

// New fills zero fields of a kind from Deps.Options.
func TestNew_FillsSpecFromOptions(t *testing.T) {
	m := message()
	f := newFixtureWith(t, worker.Options{Lease: 20 * time.Minute, Backoff: []time.Duration{7 * time.Second}}, nil, jobBody(t, m))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error { return errBoom }})

	f.once(t.Context(), 1)
	if got := f.visibility("m-0"); got != 20*time.Minute {
		t.Errorf("visibility = %v, want the options' lease 20m", got)
	}
	if got := f.requeued(); !slices.Equal(got, []time.Duration{7 * time.Second}) {
		t.Errorf("requeue delays = %v, want the options' backoff [7s]", got)
	}
}

// stepRecorder is a store that records the progress Step writes and the status it reads back.
type stepRecorder struct {
	*memstore.Store[msg]
	progress []worker.Progress
	status   worker.Status
	canceled int
}

func (r *stepRecorder) Checkpoint(_ context.Context, _ worker.Claim, p worker.Progress, _ time.Duration, _ time.Time) (worker.Status, error) {
	r.progress = append(r.progress, p)
	return r.status, nil
}

func (r *stepRecorder) MarkCanceled(context.Context, worker.Claim, time.Time) error {
	r.canceled++
	return nil
}

func epoch() time.Time { return time.Unix(0, 0) }

func TestTask_Step(t *testing.T) {
	progress := func(context.Context) (worker.Progress, error) {
		return worker.Progress{Total: 2, Succeeded: 1}, nil
	}
	newTask := func(r *stepRecorder, stop chan struct{}) *worker.Task[msg] {
		return worker.NewTask[msg](worker.Item[msg]{}, r, stop, worker.DefaultLease, epoch)
	}
	t.Run("writes progress after the step", func(t *testing.T) {
		r := &stepRecorder{Store: memstore.New[msg](itemCodec{}), status: worker.StatusRunning}
		canceled, err := newTask(r, make(chan struct{})).Step(t.Context(), progress)
		if err != nil || canceled {
			t.Fatalf("Step() = %v, %v", canceled, err)
		}
		if !slices.Equal(r.progress, []worker.Progress{{Total: 2, Succeeded: 1}}) {
			t.Errorf("progress = %v", r.progress)
		}
	})
	t.Run("releases without the step after the stop signal", func(t *testing.T) {
		stop := make(chan struct{})
		close(stop)
		called := false
		r := &stepRecorder{Store: memstore.New[msg](itemCodec{}), status: worker.StatusRunning}
		_, err := newTask(r, stop).Step(t.Context(), func(context.Context) (worker.Progress, error) {
			called = true
			return worker.Progress{}, nil
		})
		if !errors.Is(err, worker.ErrReleased) || called || len(r.progress) != 0 {
			t.Errorf("Step() error = %v, called = %v, progress = %v, want ErrReleased without the step", err, called, r.progress)
		}
	})
	t.Run("returns a step error without progress", func(t *testing.T) {
		boom := errors.New("boom")
		r := &stepRecorder{Store: memstore.New[msg](itemCodec{}), status: worker.StatusRunning}
		_, err := newTask(r, make(chan struct{})).Step(t.Context(), func(context.Context) (worker.Progress, error) {
			return worker.Progress{Total: 1}, boom
		})
		if !errors.Is(err, boom) || len(r.progress) != 0 {
			t.Errorf("Step() error = %v, progress = %v, want boom without progress", err, r.progress)
		}
	})
	t.Run("marks canceled while canceling", func(t *testing.T) {
		r := &stepRecorder{Store: memstore.New[msg](itemCodec{}), status: worker.StatusCanceling}
		canceled, err := newTask(r, make(chan struct{})).Step(t.Context(), progress)
		if err != nil || !canceled || r.canceled != 1 {
			t.Errorf("Step() = %v, %v, MarkCanceled calls = %d, want canceled once", canceled, err, r.canceled)
		}
	})
}

func parallelTask(stop <-chan struct{}) *worker.Task[msg] {
	return worker.NewTask[msg](worker.Item[msg]{}, nil, stop, worker.DefaultLease, nil)
}

// Each unit sleeps on the bubble's clock, so all units that Parallel lets start run at once and the
// peak is exactly the limit.
func TestTask_Parallel_RunsAllWithinLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var running, peak atomic.Int32
		var finished []int
		err := parallelTask(make(chan struct{})).Parallel(t.Context(), 3, 20, func(_ context.Context, _ int) error {
			n := running.Add(1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			<-time.After(time.Second)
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

func TestTask_Parallel_StopSignal_Releases(t *testing.T) {
	stop := make(chan struct{})
	var started atomic.Int32
	err := parallelTask(stop).Parallel(t.Context(), 1, 10, func(_ context.Context, i int) error {
		started.Add(1)
		if i == 1 {
			close(stop)
		}
		return nil
	}, func(context.Context, int) error { return nil })
	if !errors.Is(err, worker.ErrReleased) {
		t.Fatalf("Parallel() error = %v, want ErrReleased", err)
	}
	if started.Load() != 2 {
		t.Errorf("started %d, want 2 up to the signal", started.Load())
	}
}
