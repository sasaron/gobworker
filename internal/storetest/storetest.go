// Package storetest checks that a store driver keeps the conditions the loop relies on. Each driver
// runs the same cases.
package storetest

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"iter"
	"slices"
	"testing"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

// Msg is the message the cases store. Tenant is the partition.
type Msg struct {
	ID      string
	Kind    string
	Tenant  string
	Actor   string
	Payload []byte
}

// JobRef keys the item by tenant and ID.
func (m Msg) JobRef() worker.Ref {
	return worker.Ref{Partition: m.Tenant, ID: m.ID, Kind: m.Kind}
}

// Codec stores the actor as the meta attribute "actor_id".
type Codec struct{}

// Fields keeps the actor and the payload.
func (Codec) Fields(m Msg) (map[string]string, []byte, error) {
	return map[string]string{"actor_id": m.Actor}, m.Payload, nil
}

// Restore is the inverse of Fields.
func (Codec) Restore(ref worker.Ref, meta map[string]string, payload []byte) (Msg, error) {
	return Msg{ID: ref.ID, Kind: ref.Kind, Tenant: ref.Partition, Actor: meta["actor_id"], Payload: payload}, nil
}

// Store is a driver under test.
type Store interface {
	worker.Store[Msg]
	Cancel(ctx context.Context, partition, jobID string, now time.Time) (worker.Status, error)
	Failed(ctx context.Context, service string, since time.Time) iter.Seq2[worker.Item[Msg], error]
}

const (
	service = "reports"
	// lease differs from the default, so the cases see the lease passed in.
	lease = 10 * time.Minute
)

// Zone is the location the cases write times in; drivers under test use it too.
var Zone = time.FixedZone("UTC+9", 9*60*60)

var t0 = time.Date(2026, 9, 21, 10, 0, 0, 0, Zone)

// RandomID keeps cases apart in a shared table.
func RandomID() string { return rand.Text() }

// NewMsg returns a message in its own partition.
func NewMsg() Msg {
	return Msg{ID: RandomID(), Kind: "import", Tenant: "TENANT#" + RandomID(), Actor: "user-1", Payload: []byte("plan-1")}
}

type fixture struct {
	t     *testing.T
	store Store
}

func (f *fixture) take(m Msg, at time.Time) worker.Item[Msg] {
	f.t.Helper()
	it, err := f.store.Take(f.t.Context(), service, m, lease, at)
	if err != nil {
		f.t.Fatalf("Take() error = %v", err)
	}
	return it
}

func (f *fixture) get(m Msg) worker.Item[Msg] {
	f.t.Helper()
	it, err := f.store.Get(f.t.Context(), m.Tenant, m.ID)
	if err != nil {
		f.t.Fatalf("Get() error = %v", err)
	}
	return it
}

func claim(m Msg, attempt int) worker.Claim {
	return worker.Claim{Partition: m.Tenant, JobID: m.ID, Attempt: attempt}
}

// Run runs every case on a store from newStore.
func Run(t *testing.T, newStore func(t *testing.T) Store) {
	t.Helper()
	for name, fn := range map[string]func(*fixture){
		"take once":                                takeOnce,
		"partition isolation":                      partitionIsolation,
		"retake after expired lease":               retakeAfterExpiredLease,
		"retake exhausts failures":                 retakeExhaustsFailures,
		"checkpoint extends lease":                 checkpointExtendsLease,
		"writes after takeover":                    writesAfterTakeover,
		"fail":                                     fail,
		"fail permanent":                           failPermanent,
		"fail twice for one attempt":               failTwice,
		"fail permanent twice for one attempt":     failPermanentTwice,
		"fail at the limit twice":                  failAtLimitTwice,
		"release while finalizing":                 releaseFinalizing,
		"retake at the limit writes a reason":      retakeWritesReason,
		"finalizing fail and retake":               finalizingFailAndRetake,
		"retake expired finalizing":                retakeExpiredFinalizing,
		"release":                                  release,
		"finalize and finish":                      finalizeAndFinish,
		"cancel":                                   cancel,
		"cancellation keeps the lease":             cancellationKeepsLease,
		"cancel rejects a bad key":                 cancelRejects,
		"take rejects a bad key":                   takeRejects,
		"missing item is not found":                missing,
		"failed lists every way to fail":           failedListsEveryWay,
		"failed is newest first":                   failedNewestFirst,
		"failed leaves out earlier jobs":           failedSince,
		"failed leaves out other services":         failedOtherService,
		"failed leaves out jobs that did not fail": failedOnlyFailed,
	} {
		t.Run(name, func(t *testing.T) { fn(&fixture{t: t, store: newStore(t)}) })
	}
}

// The conditional create succeeds once; a second request for the job doesn't overwrite the item.
func takeOnce(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	if it.Status != worker.StatusRunning || it.Attempt != 1 || !it.LeaseUntil.Equal(t0.Add(lease)) {
		t.Fatalf("taken item = %+v", it)
	}
	second := m
	second.Kind = "other"
	if _, err := f.store.Take(t.Context(), service, second, lease, t0.Add(time.Hour)); !errors.Is(err, worker.ErrExists) {
		t.Fatalf("second Take() error = %v, want ErrExists", err)
	}
	got := f.get(m)
	if got.Message.Kind != m.Kind || got.Message.Actor != m.Actor || !bytes.Equal(got.Message.Payload, m.Payload) || got.Service != service ||
		got.Status != worker.StatusRunning || got.Attempt != 1 || got.Failures != 0 {
		t.Errorf("item = %+v", got)
	}
	if !got.CreatedAt.Equal(t0) || !got.LeaseUntil.Equal(t0.Add(lease)) || !got.FinishedAt.IsZero() {
		t.Errorf("times = %v %v %v", got.CreatedAt, got.LeaseUntil, got.FinishedAt)
	}
}

// The same job ID in another partition is another item: it can't be read or written from there.
func partitionIsolation(f *fixture) {
	t := f.t
	m := NewMsg()
	f.take(m, t0)
	for name, other := range map[string]string{
		"another tenant":        "TENANT#" + RandomID(),
		"another kind, same ID": "GROUP#" + m.Tenant[len("TENANT#"):],
	} {
		t.Run(name, func(t *testing.T) {
			c := worker.Claim{Partition: other, JobID: m.ID, Attempt: 1}
			if _, err := f.store.Get(t.Context(), other, m.ID); !errors.Is(err, worker.ErrNotFound) {
				t.Errorf("Get() error = %v, want ErrNotFound", err)
			}
			if _, err := f.store.Checkpoint(t.Context(), c, worker.Progress{Total: 1}, lease, t0); !errors.Is(err, worker.ErrNotFound) {
				t.Errorf("Checkpoint() error = %v, want ErrNotFound", err)
			}
			if err := f.store.Release(t.Context(), c, t0); !errors.Is(err, worker.ErrNotFound) {
				t.Errorf("Release() error = %v, want ErrNotFound", err)
			}
			if got := f.get(m); got.Progress != (worker.Progress{}) || got.ReleasedAttempt != 0 {
				t.Errorf("written from another partition: %+v", got)
			}
		})
	}
}

// A leased item can't be retaken; once the lease runs out another worker takes it over. The attempt
// grows on each take, and a lease that ran out without release counts as a failure.
func retakeAfterExpiredLease(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	for _, at := range []time.Time{t0.Add(lease - time.Second), t0.Add(lease)} {
		if _, err := f.store.Retake(t.Context(), it, true, worker.DefaultMaxErrors, lease, at); !errors.Is(err, worker.ErrConflict) {
			t.Fatalf("Retake() under lease error = %v, want ErrConflict", err)
		}
	}
	after := t0.Add(lease + time.Millisecond)
	it2, err := f.store.Retake(t.Context(), it, true, worker.DefaultMaxErrors, lease, after)
	if err != nil {
		t.Fatalf("Retake() after the lease error = %v", err)
	}
	if it2.Attempt != 2 || it2.Failures != 1 || !it2.LeaseUntil.Equal(after.Add(lease)) || it2.Status != worker.StatusRunning {
		t.Errorf("taken over item = %+v", it2)
	}
	if _, err = f.store.Retake(t.Context(), it, true, worker.DefaultMaxErrors, lease, after.Add(lease+time.Second)); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("Retake() from a stale read error = %v, want ErrConflict", err)
	}
	it3, err := f.store.Retake(t.Context(), it2, false, worker.DefaultMaxErrors, lease, after.Add(lease+time.Second))
	if err != nil || it3.Attempt != 3 || it3.Failures != 1 {
		t.Errorf("Retake() without counting = %+v, %v", it3, err)
	}
}

func retakeExhaustsFailures(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	at := t0
	for i := 1; i < worker.DefaultMaxErrors; i++ {
		at = at.Add(lease + time.Second)
		var err error
		if it, err = f.store.Retake(t.Context(), it, true, worker.DefaultMaxErrors, lease, at); err != nil {
			t.Fatalf("Retake() %d error = %v", i, err)
		}
	}
	at = at.Add(lease + time.Second)
	it, err := f.store.Retake(t.Context(), it, true, worker.DefaultMaxErrors, lease, at)
	if err != nil {
		t.Fatalf("Retake() at the limit error = %v", err)
	}
	if it.Status != worker.StatusFailed || it.Failures != worker.DefaultMaxErrors || !it.FinishedAt.Equal(at) {
		t.Errorf("item at the limit = %+v", it)
	}
}

// A checkpoint extends the lease and delays a takeover by as much. Counts are replaced, not added.
func checkpointExtendsLease(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	at := t0.Add(4 * time.Minute)
	p := worker.Progress{Total: 1000, Succeeded: 100, Failed: 3}
	for range 2 {
		st, err := f.store.Checkpoint(t.Context(), claim(m, 1), p, lease, at)
		if err != nil || st != worker.StatusRunning {
			t.Fatalf("Checkpoint() = %s, %v", st, err)
		}
	}
	if got := f.get(m); got.Progress != p || !got.LeaseUntil.Equal(at.Add(lease)) {
		t.Errorf("item = %+v", got)
	}
	if _, err := f.store.Retake(t.Context(), it, true, worker.DefaultMaxErrors, lease, t0.Add(lease+time.Minute)); !errors.Is(err, worker.ErrConflict) {
		t.Fatalf("Retake() under the extended lease error = %v, want ErrConflict", err)
	}
	if _, err := f.store.Retake(t.Context(), it, true, worker.DefaultMaxErrors, lease, at.Add(lease+time.Millisecond)); err != nil {
		t.Fatalf("Retake() after the extended lease error = %v", err)
	}
}

// After a takeover, the old handler's checkpoint, failure, release and finalize all miss.
func writesAfterTakeover(f *fixture) {
	t := f.t
	m := NewMsg()
	old := f.take(m, t0)
	at := t0.Add(lease + time.Second)
	cur, err := f.store.Retake(t.Context(), old, true, worker.DefaultMaxErrors, lease, at)
	if err != nil {
		t.Fatalf("Retake() error = %v", err)
	}
	p := worker.Progress{Total: 1000, Succeeded: 600}
	if st, err := f.store.Checkpoint(t.Context(), claim(m, cur.Attempt), p, lease, at); err != nil || st != worker.StatusRunning {
		t.Fatalf("new holder's Checkpoint() = %s, %v", st, err)
	}
	later := at.Add(time.Minute)
	stale := claim(m, old.Attempt)
	if _, err := f.store.Checkpoint(t.Context(), stale, worker.Progress{Total: 1000, Succeeded: 100, Failed: 1}, lease, later); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("old Checkpoint() error = %v, want ErrConflict", err)
	}
	if _, err := f.store.Fail(t.Context(), stale, "old", false, worker.DefaultMaxErrors, later); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("old Fail() error = %v, want ErrConflict", err)
	}
	if err := f.store.Release(t.Context(), stale, later); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("old Release() error = %v, want ErrConflict", err)
	}
	if err := f.store.Finalize(t.Context(), stale, lease, later); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("old Finalize() error = %v, want ErrConflict", err)
	}
	got := f.get(m)
	if got.Progress != p || !got.LeaseUntil.Equal(at.Add(lease)) || got.Failures != 1 || got.ReleasedAttempt != 0 || got.Status != worker.StatusRunning {
		t.Errorf("the old handler wrote: %+v", got)
	}
}

// A failure writes the reason and attempt, counts, and ends the lease; at the limit the item fails.
func fail(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	at := t0
	for i := 1; i <= worker.DefaultMaxErrors; i++ {
		at = at.Add(time.Minute)
		reason := fmt.Sprintf("reason %d", i)
		got, err := f.store.Fail(t.Context(), claim(m, it.Attempt), reason, false, worker.DefaultMaxErrors, at)
		if err != nil {
			t.Fatalf("Fail() %d error = %v", i, err)
		}
		if got.Failures != i || got.FailureAttempt != it.Attempt || got.FailureReason != reason || !got.LeaseUntil.Equal(at) {
			t.Errorf("item after failure %d = %+v", i, got)
		}
		if i < worker.DefaultMaxErrors {
			if got.Status != worker.StatusRunning {
				t.Errorf("failure %d made it %s", i, got.Status)
			}
			if it, err = f.store.Retake(t.Context(), got, false, worker.DefaultMaxErrors, lease, at.Add(time.Second)); err != nil {
				t.Fatalf("Retake() error = %v", err)
			}
			continue
		}
		if got.Status != worker.StatusFailed || !got.FinishedAt.Equal(at) {
			t.Errorf("item at the limit = %+v", got)
		}
	}
}

// A permanent failure fails in one write. A canceling job only counts it and is left to the cancellation.
func failPermanent(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	at := t0.Add(time.Minute)
	got, err := f.store.Fail(t.Context(), worker.ClaimOf(it), "unreadable", true, worker.DefaultMaxErrors, at)
	if err != nil {
		t.Fatalf("Fail() error = %v", err)
	}
	if got.Status != worker.StatusFailed || got.Failures != 1 || got.FailureReason != "unreadable" || !got.FinishedAt.Equal(at) {
		t.Errorf("item = %+v", got)
	}

	canceling := NewMsg()
	it = f.take(canceling, t0)
	if _, err = f.store.Cancel(t.Context(), canceling.Tenant, canceling.ID, t0); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	got, err = f.store.Fail(t.Context(), worker.ClaimOf(it), "unreadable", true, worker.DefaultMaxErrors, at)
	if err != nil {
		t.Fatalf("Fail() while canceling error = %v", err)
	}
	if got.Status != worker.StatusCanceling || got.Failures != 1 {
		t.Errorf("canceling item = %+v", got)
	}
}

// failAgain fails one attempt twice, as a client does that lost the first answer.
func failAgain(f *fixture, permanent bool, maxErrors int) worker.Item[Msg] {
	f.t.Helper()
	it := f.take(NewMsg(), t0)
	var got worker.Item[Msg]
	for range 2 {
		var err error
		if got, err = f.store.Fail(f.t.Context(), worker.ClaimOf(it), "boom", permanent, maxErrors, t0); err != nil {
			f.t.Fatalf("Fail() error = %v", err)
		}
	}
	return got
}

func failTwice(f *fixture) {
	if got := failAgain(f, false, 5); got.Status != worker.StatusRunning || got.Failures != 1 {
		f.t.Errorf("item = %s with %d failures, want running with 1", got.Status, got.Failures)
	}
}

func failPermanentTwice(f *fixture) {
	if got := failAgain(f, true, 5); got.Status != worker.StatusFailed || got.Failures != 1 {
		f.t.Errorf("item = %s with %d failures, want failed with 1", got.Status, got.Failures)
	}
}

func failAtLimitTwice(f *fixture) {
	if got := failAgain(f, false, 1); got.Status != worker.StatusFailed || got.Failures != 1 {
		f.t.Errorf("item = %s with %d failures, want failed with 1", got.Status, got.Failures)
	}
}

func releaseFinalizing(f *fixture) {
	it := f.take(NewMsg(), t0)
	c := worker.ClaimOf(it)
	if err := f.store.Finalize(f.t.Context(), c, lease, t0); err != nil {
		f.t.Fatalf("Finalize() error = %v", err)
	}
	at := t0.Add(time.Minute)
	if err := f.store.Release(f.t.Context(), c, at); err != nil {
		f.t.Fatalf("Release() error = %v", err)
	}
	if got := f.get(it.Message); got.ReleasedAttempt != 1 || !got.LeaseUntil.Equal(at) {
		f.t.Errorf("item = %+v, want attempt 1 released at %v", got, at)
	}
}

func retakeWritesReason(f *fixture) {
	it := f.take(NewMsg(), t0)
	got, err := f.store.Retake(f.t.Context(), it, true, 1, lease, t0.Add(lease+time.Second))
	if err != nil {
		f.t.Fatalf("Retake() error = %v", err)
	}
	if want := "gobworker: lease ran out before the attempt ended"; got.FailureReason != want {
		f.t.Errorf("reason = %q, want %q", got.FailureReason, want)
	}
}

// Failures after finalizing count too and fail at the limit or when permanent. An expired lease
// goes back to running.
func finalizingFailAndRetake(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	at := t0.Add(time.Minute)
	if err := f.store.Finalize(t.Context(), worker.ClaimOf(it), lease, at); err != nil {
		t.Fatalf("Finalize() error = %v", err)
	}
	got, err := f.store.Fail(t.Context(), worker.ClaimOf(it), "can't put", false, worker.DefaultMaxErrors, at)
	if err != nil || got.Status != worker.StatusFinalizing || got.Failures != 1 {
		t.Fatalf("Fail() while finalizing = %+v, %v", got, err)
	}
	retaken, err := f.store.Retake(t.Context(), got, false, worker.DefaultMaxErrors, lease, at.Add(time.Second))
	if err != nil {
		t.Fatalf("Retake() error = %v", err)
	}
	if retaken.Status != worker.StatusRunning || retaken.Attempt != 2 || retaken.Failures != 1 {
		t.Errorf("retaken item = %+v", retaken)
	}
	if err = f.store.Finalize(t.Context(), worker.ClaimOf(retaken), lease, at.Add(time.Minute)); err != nil {
		t.Fatalf("Finalize() after retake error = %v", err)
	}
	got, err = f.store.Fail(t.Context(), worker.ClaimOf(retaken), "unreadable", true, worker.DefaultMaxErrors, at.Add(time.Minute))
	if err != nil || got.Status != worker.StatusFailed || got.Failures != 2 {
		t.Errorf("permanent failure while finalizing = %+v, %v", got, err)
	}
}

// A finalizing lease that ran out with no release or failure is retaken as a failure; at the limit it fails.
func retakeExpiredFinalizing(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	if err := f.store.Finalize(t.Context(), worker.ClaimOf(it), lease, t0); err != nil {
		t.Fatalf("Finalize() error = %v", err)
	}
	after := t0.Add(lease + time.Second)
	if _, err := f.store.Retake(t.Context(), f.get(m), true, 1, lease, after); err != nil {
		t.Fatalf("Retake() with limit 1 error = %v", err)
	}
	if got := f.get(m); got.Status != worker.StatusFailed || got.Failures != 1 {
		t.Errorf("item at the limit = %+v", got)
	}

	other := NewMsg()
	it = f.take(other, t0)
	if err := f.store.Finalize(t.Context(), worker.ClaimOf(it), lease, t0); err != nil {
		t.Fatalf("Finalize() error = %v", err)
	}
	got, err := f.store.Retake(t.Context(), f.get(other), true, worker.DefaultMaxErrors, lease, after)
	if err != nil || got.Status != worker.StatusRunning || got.Attempt != 2 || got.Failures != 1 {
		t.Errorf("retaken item = %+v, %v", got, err)
	}
}

// A job released on the stop signal keeps the released attempt and doesn't count a failure.
func release(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	at := t0.Add(time.Minute)
	if err := f.store.Release(t.Context(), claim(m, it.Attempt), at); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	got := f.get(m)
	if got.ReleasedAttempt != 1 || got.Failures != 0 || !got.LeaseUntil.Equal(at) || got.Status != worker.StatusRunning {
		t.Errorf("item = %+v", got)
	}
	if _, err := f.store.Retake(t.Context(), got, false, worker.DefaultMaxErrors, lease, at.Add(time.Second)); err != nil {
		t.Errorf("Retake() after release error = %v", err)
	}
}

// A job ends through finalizing. A checkpoint or a second finalize after finalizing misses.
func finalizeAndFinish(f *fixture) {
	t := f.t
	m := NewMsg()
	f.take(m, t0)
	at := t0.Add(time.Minute)
	if err := f.store.Finalize(t.Context(), claim(m, 1), lease, at); err != nil {
		t.Fatalf("Finalize() error = %v", err)
	}
	if err := f.store.Finalize(t.Context(), claim(m, 1), lease, at); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("second Finalize() error = %v, want ErrConflict", err)
	}
	if _, err := f.store.Checkpoint(t.Context(), claim(m, 1), worker.Progress{}, lease, at); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("Checkpoint() while finalizing error = %v, want ErrConflict", err)
	}
	if got := f.get(m); got.Status != worker.StatusFinalizing || !got.LeaseUntil.Equal(at.Add(lease)) {
		t.Errorf("finalizing item = %+v", got)
	}
	done := at.Add(time.Minute)
	if err := f.store.Finish(t.Context(), claim(m, 1), "result-1", done); err != nil {
		t.Fatalf("Finish() error = %v", err)
	}
	if got := f.get(m); got.Status != worker.StatusSucceeded || got.Result != "result-1" || !got.FinishedAt.Equal(done) {
		t.Errorf("terminal item = %+v", got)
	}
	if err := f.store.Finish(t.Context(), claim(m, 1), "", done); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("Finish() after the end error = %v, want ErrConflict", err)
	}
}

func cancel(f *fixture) {
	cancelBeforeTake(f)
	cancelWhileRunning(f)
	cancelAfterLease(f)
}

// Canceling before the take makes a canceled item, which the take's conditional create then hits.
func cancelBeforeTake(f *fixture) {
	t := f.t
	m := NewMsg()
	st, err := f.store.Cancel(t.Context(), m.Tenant, m.ID, t0)
	if err != nil || st != worker.StatusCanceled {
		t.Fatalf("Cancel() before the take = %s, %v", st, err)
	}
	if _, err := f.store.Take(t.Context(), service, m, lease, t0); !errors.Is(err, worker.ErrExists) {
		t.Errorf("Take() after cancel error = %v, want ErrExists", err)
	}
	got := f.get(m)
	if got.Status != worker.StatusCanceled || got.Attempt != 0 || got.Message.Kind != "" || !got.FinishedAt.Equal(t0) {
		t.Errorf("canceled item = %+v", got)
	}
	if ref := got.Message.JobRef(); ref.Partition != m.Tenant || ref.ID != m.ID {
		t.Errorf("canceled item key = %q, %q, want %q, %q", ref.Partition, ref.ID, m.Tenant, m.ID)
	}
	if st, err := f.store.Cancel(t.Context(), m.Tenant, m.ID, t0); err != nil || st != worker.StatusCanceled {
		t.Errorf("second Cancel() = %s, %v", st, err)
	}
}

// A running job becomes canceling, and canceling ends as canceled at a checkpoint.
func cancelWhileRunning(f *fixture) {
	t := f.t
	m := NewMsg()
	f.take(m, t0)
	if st, err := f.store.Cancel(t.Context(), m.Tenant, m.ID, t0); err != nil || st != worker.StatusCanceling {
		t.Fatalf("Cancel() while running = %s, %v", st, err)
	}
	if st, err := f.store.Checkpoint(t.Context(), claim(m, 1), worker.Progress{Total: 10, Succeeded: 5}, lease, t0); err != nil || st != worker.StatusCanceling {
		t.Fatalf("Checkpoint() while canceling = %s, %v", st, err)
	}
	if err := f.store.MarkCanceled(t.Context(), claim(m, 1), t0.Add(time.Second)); err != nil {
		t.Fatalf("MarkCanceled() error = %v", err)
	}
	if got := f.get(m); got.Status != worker.StatusCanceled || got.Progress.Succeeded != 5 {
		t.Errorf("item ended at a checkpoint = %+v", got)
	}
}

// The loop tells a cancellation of the handler from one after the lease by these times.
func cancellationKeepsLease(f *fixture) {
	t := f.t
	for name, tc := range map[string]struct {
		write func(ctx context.Context, c worker.Claim, now time.Time) error
		at    time.Time
	}{
		"MarkCanceled":  {f.store.MarkCanceled, t0.Add(time.Second)},
		"CancelExpired": {f.store.CancelExpired, t0.Add(lease + time.Second)},
	} {
		m := NewMsg()
		f.take(m, t0)
		if _, err := f.store.Cancel(t.Context(), m.Tenant, m.ID, t0); err != nil {
			t.Fatal(err)
		}
		if err := tc.write(t.Context(), claim(m, 1), tc.at); err != nil {
			t.Fatalf("%s() error = %v", name, err)
		}
		if got := f.get(m); !got.FinishedAt.Equal(tc.at) || !got.LeaseUntil.Equal(t0.Add(lease)) {
			t.Errorf("after %s, finished = %v, lease = %v, want %v and %v", name, got.FinishedAt, got.LeaseUntil, tc.at, t0.Add(lease))
		}
	}
}

// Without a checkpoint, canceling ends as canceled on the next receive after the lease.
func cancelAfterLease(f *fixture) {
	t := f.t
	m := NewMsg()
	it := f.take(m, t0)
	if _, err := f.store.Cancel(t.Context(), m.Tenant, m.ID, t0); err != nil {
		t.Fatal(err)
	}
	seen := f.get(m)
	if err := f.store.CancelExpired(t.Context(), worker.ClaimOf(seen), t0.Add(time.Minute)); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("CancelExpired() under lease error = %v, want ErrConflict", err)
	}
	if err := f.store.CancelExpired(t.Context(), worker.ClaimOf(seen), t0.Add(lease+time.Second)); err != nil {
		t.Fatalf("CancelExpired() error = %v", err)
	}
	if got := f.get(m); got.Status != worker.StatusCanceled || got.Attempt != it.Attempt {
		t.Errorf("item after the lease = %+v", got)
	}
}

var badKeys = [][2]string{{"TENANT#t-1", ""}, {"TENANT#t-1", "a#JOB#b"}, {"", "job-1"}}

func cancelRejects(f *fixture) {
	t := f.t
	for _, c := range badKeys {
		if _, err := f.store.Cancel(t.Context(), c[0], c[1], t0); !errors.Is(err, worker.ErrInvalid) {
			t.Errorf("Cancel(%q, %q) error = %v, want ErrInvalid", c[0], c[1], err)
		}
	}
}

func takeRejects(f *fixture) {
	t := f.t
	for _, c := range badKeys {
		m := Msg{ID: c[1], Kind: "import", Tenant: c[0], Actor: "user-1"}
		if _, err := f.store.Take(t.Context(), service, m, lease, t0); !errors.Is(err, worker.ErrInvalid) {
			t.Errorf("Take(%q, %q) error = %v, want ErrInvalid", c[0], c[1], err)
		}
	}
}

func missing(f *fixture) {
	t := f.t
	m := NewMsg()
	if _, err := f.store.Get(t.Context(), m.Tenant, m.ID); !errors.Is(err, worker.ErrNotFound) {
		t.Errorf("Get() error = %v, want ErrNotFound", err)
	}
	if err := f.store.Finalize(t.Context(), claim(m, 1), lease, t0); !errors.Is(err, worker.ErrNotFound) {
		t.Errorf("Finalize() error = %v, want ErrNotFound", err)
	}
}

// ownService keeps a case's failed jobs apart from those of other cases in a shared table.
func ownService() string { return "svc-" + RandomID() }

func (f *fixture) failAs(svc string, at time.Time) Msg {
	f.t.Helper()
	m := NewMsg()
	it, err := f.store.Take(f.t.Context(), svc, m, lease, t0)
	if err != nil {
		f.t.Fatalf("Take() error = %v", err)
	}
	if _, err := f.store.Fail(f.t.Context(), worker.ClaimOf(it), "broken", true, worker.DefaultMaxErrors, at); err != nil {
		f.t.Fatalf("Fail() error = %v", err)
	}
	return m
}

func (f *fixture) failed(svc string, since time.Time) []string {
	f.t.Helper()
	ids := []string{}
	for it, err := range f.store.Failed(f.t.Context(), svc, since) {
		if err != nil {
			f.t.Fatalf("Failed() error = %v", err)
		}
		if it.Status != worker.StatusFailed || it.Service != svc {
			f.t.Errorf("Failed() yielded %+v, want a failed job of %s", it, svc)
		}
		ids = append(ids, it.Message.ID)
	}
	return ids
}

func failedListsEveryWay(f *fixture) {
	t := f.t
	svc := ownService()
	permanent := f.failAs(svc, t0.Add(time.Minute))

	limit := NewMsg()
	it, err := f.store.Take(t.Context(), svc, limit, lease, t0)
	if err != nil {
		t.Fatalf("Take() error = %v", err)
	}
	if _, err = f.store.Fail(t.Context(), worker.ClaimOf(it), "broken", false, 1, t0.Add(2*time.Minute)); err != nil {
		t.Fatalf("Fail() at the limit error = %v", err)
	}

	takeover := NewMsg()
	if it, err = f.store.Take(t.Context(), svc, takeover, lease, t0); err != nil {
		t.Fatalf("Take() error = %v", err)
	}
	if _, err := f.store.Retake(t.Context(), it, true, 1, lease, t0.Add(lease+time.Second)); err != nil {
		t.Fatalf("Retake() at the limit error = %v", err)
	}

	got := f.failed(svc, t0)
	if want := []string{takeover.ID, limit.ID, permanent.ID}; !slices.Equal(got, want) {
		t.Errorf("Failed() = %v, want %v", got, want)
	}
}

func failedNewestFirst(f *fixture) {
	svc := ownService()
	second := f.failAs(svc, t0.Add(2*time.Minute))
	first := f.failAs(svc, t0.Add(time.Minute))
	third := f.failAs(svc, t0.Add(3*time.Minute))

	got := f.failed(svc, t0)
	if want := []string{third.ID, second.ID, first.ID}; !slices.Equal(got, want) {
		f.t.Errorf("Failed() = %v, want %v", got, want)
	}
}

func failedSince(f *fixture) {
	svc := ownService()
	f.failAs(svc, t0.Add(time.Minute))
	at := f.failAs(svc, t0.Add(2*time.Minute))
	after := f.failAs(svc, t0.Add(3*time.Minute))

	got := f.failed(svc, t0.Add(2*time.Minute))
	if want := []string{after.ID, at.ID}; !slices.Equal(got, want) {
		f.t.Errorf("Failed() = %v, want %v", got, want)
	}
}

func failedOtherService(f *fixture) {
	svc := ownService()
	mine := f.failAs(svc, t0.Add(time.Minute))
	f.failAs(ownService(), t0.Add(time.Minute))

	got := f.failed(svc, t0)
	if want := []string{mine.ID}; !slices.Equal(got, want) {
		f.t.Errorf("Failed() = %v, want %v", got, want)
	}
}

func failedOnlyFailed(f *fixture) {
	t := f.t
	svc := ownService()
	running := NewMsg()
	if _, err := f.store.Take(t.Context(), svc, running, lease, t0); err != nil {
		t.Fatalf("Take() error = %v", err)
	}
	done := NewMsg()
	it, err := f.store.Take(t.Context(), svc, done, lease, t0)
	if err != nil {
		t.Fatalf("Take() error = %v", err)
	}
	if err := f.store.Finalize(t.Context(), worker.ClaimOf(it), lease, t0); err != nil {
		t.Fatalf("Finalize() error = %v", err)
	}
	if err := f.store.Finish(t.Context(), worker.ClaimOf(it), "ok", t0.Add(time.Minute)); err != nil {
		t.Fatalf("Finish() error = %v", err)
	}

	if got := f.failed(svc, t0); len(got) != 0 {
		t.Errorf("Failed() = %v, want none", got)
	}
}
