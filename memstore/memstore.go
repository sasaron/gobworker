// Package memstore keeps job items in memory, with the same conditions as the dynamostore driver.
// It is for tests and local runs: items are not shared between processes and never expire.
package memstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/sasaron/gobworker"
)

type key struct{ partition, jobID string }

// Store is an in-memory gobworker.Store. It is safe for concurrent use.
type Store[M gobworker.Message] struct {
	mu    sync.Mutex
	codec gobworker.ItemCodec[M]
	rows  map[key]gobworker.Item[M]
}

// New passes messages through codec on take, as a persistent store would.
func New[M gobworker.Message](codec gobworker.ItemCodec[M]) *Store[M] {
	return &Store[M]{codec: codec, rows: map[key]gobworker.Item[M]{}}
}

func keyOf[M gobworker.Message](it gobworker.Item[M]) key {
	ref := it.Message.JobRef()
	return key{ref.Partition, ref.ID}
}

// Put writes it as is, for setting up a state.
func (s *Store[M]) Put(it gobworker.Item[M]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[keyOf(it)] = it
}

// Take creates a running item.
func (s *Store[M]) Take(_ context.Context, service string, m M, lease time.Duration, now time.Time) (gobworker.Item[M], error) {
	ref := m.JobRef()
	if err := gobworker.ValidateKey(ref.Partition, ref.ID); err != nil {
		return gobworker.Item[M]{}, err
	}
	f, err := s.codec.Fields(m)
	if err != nil {
		return gobworker.Item[M]{}, fmt.Errorf("memstore: can't encode the message: %w", err)
	}
	if m, err = s.codec.Restore(ref, f); err != nil {
		return gobworker.Item[M]{}, fmt.Errorf("memstore: can't decode the message: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	it := gobworker.Item[M]{Message: m, Service: service, Status: gobworker.StatusRunning, CreatedAt: now, LeaseUntil: now.Add(lease), Attempt: 1}
	k := keyOf(it)
	if _, ok := s.rows[k]; ok {
		return gobworker.Item[M]{}, gobworker.ErrExists
	}
	s.rows[k] = it
	return it, nil
}

// Get returns the item, or ErrNotFound.
func (s *Store[M]) Get(_ context.Context, partition, jobID string) (gobworker.Item[M], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.rows[key{partition, jobID}]
	if !ok {
		return gobworker.Item[M]{}, gobworker.ErrNotFound
	}
	return it, nil
}

type conflictError struct{ status gobworker.Status }

func (c *conflictError) Error() string {
	return fmt.Sprintf("%v: %s", gobworker.ErrConflict, c.status)
}
func (c *conflictError) Is(target error) bool { return target == gobworker.ErrConflict }

// update applies fn when the item exists and cond holds.
func (s *Store[M]) update(k key, cond func(gobworker.Item[M]) bool, fn func(*gobworker.Item[M])) (gobworker.Item[M], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.rows[k]
	if !ok {
		return gobworker.Item[M]{}, gobworker.ErrNotFound
	}
	if !cond(it) {
		return gobworker.Item[M]{}, &conflictError{status: it.Status}
	}
	fn(&it)
	s.rows[k] = it
	return it, nil
}

func claimKey(c gobworker.Claim) key { return key{c.Partition, c.JobID} }

func in(st gobworker.Status, ss ...gobworker.Status) bool { return slices.Contains(ss, st) }

// Retake takes an item whose lease has expired, counting a failure when countFailure is set.
func (s *Store[M]) Retake(_ context.Context, seen gobworker.Item[M], countFailure bool, maxErrors int, lease time.Duration, now time.Time) (gobworker.Item[M], error) {
	failures := seen.Failures
	if countFailure {
		failures++
	}
	return s.update(keyOf(seen), func(it gobworker.Item[M]) bool {
		return in(it.Status, gobworker.StatusRunning, gobworker.StatusFinalizing) && it.Attempt == seen.Attempt && it.Failures == seen.Failures && it.LeaseUntil.Before(now)
	}, func(it *gobworker.Item[M]) {
		it.Failures = failures
		if failures >= maxErrors {
			it.Status, it.FinishedAt = gobworker.StatusFailed, now
			return
		}
		it.Attempt = seen.Attempt + 1
		it.LeaseUntil = now.Add(lease)
		it.Status = gobworker.StatusRunning
	})
}

// CancelExpired ends a canceling item whose lease has expired.
func (s *Store[M]) CancelExpired(_ context.Context, c gobworker.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it gobworker.Item[M]) bool {
		return it.Status == gobworker.StatusCanceling && it.Attempt == c.Attempt && it.LeaseUntil.Before(now)
	}, func(it *gobworker.Item[M]) { it.Status, it.FinishedAt = gobworker.StatusCanceled, now })
	return err
}

// Release gives up the lease of a running item so another take can start at once.
func (s *Store[M]) Release(_ context.Context, c gobworker.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it gobworker.Item[M]) bool {
		return in(it.Status, gobworker.StatusRunning, gobworker.StatusCanceling) && it.Attempt == c.Attempt
	}, func(it *gobworker.Item[M]) { it.ReleasedAttempt, it.LeaseUntil = c.Attempt, now })
	return err
}

// Fail records a failure; it fails the job when permanent or at maxErrors.
func (s *Store[M]) Fail(_ context.Context, c gobworker.Claim, reason string, permanent bool, maxErrors int, now time.Time) (gobworker.Item[M], error) {
	count := func(it *gobworker.Item[M]) {
		it.Failures++
		it.FailureAttempt, it.FailureReason, it.LeaseUntil = c.Attempt, reason, now
	}
	failable := func(it gobworker.Item[M]) bool {
		return in(it.Status, gobworker.StatusRunning, gobworker.StatusFinalizing) && it.Attempt == c.Attempt
	}
	if permanent {
		it, err := s.update(claimKey(c), failable, func(it *gobworker.Item[M]) {
			count(it)
			it.Status, it.FinishedAt = gobworker.StatusFailed, now
		})
		if cerr, ok := errors.AsType[*conflictError](err); !ok || cerr.status != gobworker.StatusCanceling {
			return it, err
		}
	}
	it, err := s.update(claimKey(c), func(it gobworker.Item[M]) bool {
		return in(it.Status, gobworker.StatusRunning, gobworker.StatusCanceling, gobworker.StatusFinalizing) && it.Attempt == c.Attempt
	}, count)
	if err != nil {
		return gobworker.Item[M]{}, err
	}
	if it.Status == gobworker.StatusCanceling || it.Failures < maxErrors {
		return it, nil
	}
	return s.update(claimKey(c), failable, func(it *gobworker.Item[M]) { it.Status, it.FinishedAt = gobworker.StatusFailed, now })
}

// Checkpoint saves progress, extends the lease and returns the status.
func (s *Store[M]) Checkpoint(_ context.Context, c gobworker.Claim, p gobworker.Progress, lease time.Duration, now time.Time) (gobworker.Status, error) {
	it, err := s.update(claimKey(c), func(it gobworker.Item[M]) bool {
		return in(it.Status, gobworker.StatusRunning, gobworker.StatusCanceling) && it.Attempt == c.Attempt
	}, func(it *gobworker.Item[M]) { it.Progress, it.LeaseUntil = p, now.Add(lease) })
	if err != nil {
		return "", err
	}
	return it.Status, nil
}

// Finalize moves a running item to finalizing.
func (s *Store[M]) Finalize(_ context.Context, c gobworker.Claim, lease time.Duration, now time.Time) error {
	_, err := s.update(claimKey(c), func(it gobworker.Item[M]) bool {
		return it.Status == gobworker.StatusRunning && it.Attempt == c.Attempt
	}, func(it *gobworker.Item[M]) { it.Status, it.LeaseUntil = gobworker.StatusFinalizing, now.Add(lease) })
	return err
}

// Finish ends a finalizing item as succeeded.
func (s *Store[M]) Finish(_ context.Context, c gobworker.Claim, result string, now time.Time) error {
	_, err := s.update(claimKey(c), func(it gobworker.Item[M]) bool {
		return it.Status == gobworker.StatusFinalizing && it.Attempt == c.Attempt
	}, func(it *gobworker.Item[M]) {
		it.Status, it.Result, it.FinishedAt = gobworker.StatusSucceeded, result, now
	})
	return err
}

// MarkCanceled ends a canceling item as canceled.
func (s *Store[M]) MarkCanceled(_ context.Context, c gobworker.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it gobworker.Item[M]) bool {
		return it.Status == gobworker.StatusCanceling && it.Attempt == c.Attempt
	}, func(it *gobworker.Item[M]) { it.Status, it.FinishedAt = gobworker.StatusCanceled, now })
	return err
}

// Cancel cancels a job. A job not taken yet gets a canceled item, so a later take fails with
// ErrExists; its message is the codec's Restore of the key with empty fields. A running job becomes canceling and its handler or the
// next receive ends it. Other statuses are returned as they are.
func (s *Store[M]) Cancel(_ context.Context, partition, jobID string, now time.Time) (gobworker.Status, error) {
	if err := gobworker.ValidateKey(partition, jobID); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k := key{partition, jobID}
	it, ok := s.rows[k]
	if !ok {
		m, err := s.codec.Restore(gobworker.Ref{Partition: partition, ID: jobID}, gobworker.Fields{})
		if err != nil {
			return "", fmt.Errorf("memstore: can't decode the message: %w", err)
		}
		s.rows[k] = gobworker.Item[M]{Message: m, Status: gobworker.StatusCanceled, CreatedAt: now, FinishedAt: now}
		return gobworker.StatusCanceled, nil
	}
	if it.Status != gobworker.StatusRunning {
		return it.Status, nil
	}
	it.Status = gobworker.StatusCanceling
	s.rows[k] = it
	return gobworker.StatusCanceling, nil
}
