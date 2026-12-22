// Package memstore keeps job items in memory, with the same conditions as the dynamostore driver.
// It is for tests and local runs: items are not shared between processes and never expire.
package memstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync"
	"time"

	"github.com/sasaron/gobworker/internal/worker"
)

type key struct{ partition, jobID string }

// Store is an in-memory worker.Store. It is safe for concurrent use.
type Store[M worker.Message] struct {
	mu    sync.Mutex
	codec worker.ItemCodec[M]
	rows  map[key]worker.Item[M]
}

// New passes messages through codec on take, as a persistent store would.
func New[M worker.Message](codec worker.ItemCodec[M]) *Store[M] {
	return &Store[M]{codec: codec, rows: map[key]worker.Item[M]{}}
}

func keyOf[M worker.Message](it worker.Item[M]) key {
	ref := it.Message.JobRef()
	return key{ref.Partition, ref.ID}
}

// Put writes it as is, for setting up a state.
func (s *Store[M]) Put(it worker.Item[M]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[keyOf(it)] = it
}

// Take creates a running item.
func (s *Store[M]) Take(_ context.Context, service string, m M, lease time.Duration, now time.Time) (worker.Item[M], error) {
	ref := m.JobRef()
	if err := worker.ValidateKey(ref.Partition, ref.ID); err != nil {
		return worker.Item[M]{}, err
	}
	meta, payload, err := s.codec.Fields(m)
	if err != nil {
		return worker.Item[M]{}, fmt.Errorf("memstore: can't encode the message: %w", err)
	}
	if m, err = s.codec.Restore(ref, meta, payload); err != nil {
		return worker.Item[M]{}, fmt.Errorf("memstore: can't decode the message: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	it := worker.Item[M]{Message: m, Service: service, Status: worker.StatusRunning, CreatedAt: now, LeaseUntil: now.Add(lease), Attempt: 1}
	k := keyOf(it)
	if _, ok := s.rows[k]; ok {
		return worker.Item[M]{}, worker.ErrExists
	}
	s.rows[k] = it
	return it, nil
}

// Get returns the item, or ErrNotFound.
func (s *Store[M]) Get(_ context.Context, partition, jobID string) (worker.Item[M], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.rows[key{partition, jobID}]
	if !ok {
		return worker.Item[M]{}, worker.ErrNotFound
	}
	return it, nil
}

// Failed yields the jobs service took that failed at or after since, newest first.
func (s *Store[M]) Failed(_ context.Context, service string, since time.Time) iter.Seq2[worker.Item[M], error] {
	s.mu.Lock()
	var failed []worker.Item[M]
	for _, it := range s.rows {
		if it.Service == service && it.Status == worker.StatusFailed && !it.FinishedAt.Before(since) {
			failed = append(failed, it)
		}
	}
	s.mu.Unlock()
	slices.SortFunc(failed, func(a, b worker.Item[M]) int { return cmp.Compare(b.FinishedAt.UnixNano(), a.FinishedAt.UnixNano()) })
	return func(yield func(worker.Item[M], error) bool) {
		for _, it := range failed {
			if !yield(it, nil) {
				return
			}
		}
	}
}

type conflictError struct{ status worker.Status }

func (c *conflictError) Error() string {
	return fmt.Sprintf("%v: %s", worker.ErrConflict, c.status)
}
func (c *conflictError) Is(target error) bool { return target == worker.ErrConflict }

// update applies fn when the item exists and cond holds.
func (s *Store[M]) update(k key, cond func(worker.Item[M]) bool, fn func(*worker.Item[M])) (worker.Item[M], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.rows[k]
	if !ok {
		return worker.Item[M]{}, worker.ErrNotFound
	}
	if !cond(it) {
		return worker.Item[M]{}, &conflictError{status: it.Status}
	}
	fn(&it)
	s.rows[k] = it
	return it, nil
}

func claimKey(c worker.Claim) key { return key{c.Partition, c.JobID} }

func in(st worker.Status, ss ...worker.Status) bool { return slices.Contains(ss, st) }

// Retake takes an item whose lease has expired, counting a failure when countFailure is set.
func (s *Store[M]) Retake(_ context.Context, seen worker.Item[M], countFailure bool, maxErrors int, lease time.Duration, now time.Time) (worker.Item[M], error) {
	failures := seen.Failures
	if countFailure {
		failures++
	}
	return s.update(keyOf(seen), func(it worker.Item[M]) bool {
		return in(it.Status, worker.StatusRunning, worker.StatusFinalizing) && it.Attempt == seen.Attempt && it.Failures == seen.Failures && it.LeaseUntil.Before(now)
	}, func(it *worker.Item[M]) {
		it.Failures = failures
		if failures >= maxErrors {
			it.Status, it.FinishedAt = worker.StatusFailed, now
			if countFailure {
				it.FailureReason = worker.LeaseExpiredReason
			}
			return
		}
		it.Attempt = seen.Attempt + 1
		it.LeaseUntil = now.Add(lease)
		it.Status = worker.StatusRunning
	})
}

// CancelExpired ends a canceling item whose lease has expired.
func (s *Store[M]) CancelExpired(_ context.Context, c worker.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it worker.Item[M]) bool {
		return it.Status == worker.StatusCanceling && it.Attempt == c.Attempt && it.LeaseUntil.Before(now)
	}, func(it *worker.Item[M]) { it.Status, it.FinishedAt = worker.StatusCanceled, now })
	return err
}

// Release gives up the lease of a running item so another take can start at once.
func (s *Store[M]) Release(_ context.Context, c worker.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it worker.Item[M]) bool {
		return in(it.Status, worker.StatusRunning, worker.StatusCanceling, worker.StatusFinalizing) && it.Attempt == c.Attempt
	}, func(it *worker.Item[M]) { it.ReleasedAttempt, it.LeaseUntil = c.Attempt, now })
	return err
}

// Fail records a failure; it fails the job when permanent or at maxErrors. A second Fail of one
// attempt returns the item as the first left it.
func (s *Store[M]) Fail(ctx context.Context, c worker.Claim, reason string, permanent bool, maxErrors int, now time.Time) (worker.Item[M], error) {
	if it, err := s.Get(ctx, c.Partition, c.JobID); err == nil && it.Attempt == c.Attempt && it.FailureAttempt == c.Attempt {
		return it, nil
	}
	count := func(it *worker.Item[M]) {
		it.Failures++
		it.FailureAttempt, it.FailureReason, it.LeaseUntil = c.Attempt, reason, now
	}
	failable := func(it worker.Item[M]) bool {
		return in(it.Status, worker.StatusRunning, worker.StatusFinalizing) && it.Attempt == c.Attempt
	}
	if permanent {
		it, err := s.update(claimKey(c), failable, func(it *worker.Item[M]) {
			count(it)
			it.Status, it.FinishedAt = worker.StatusFailed, now
		})
		if cerr, ok := errors.AsType[*conflictError](err); !ok || cerr.status != worker.StatusCanceling {
			return it, err
		}
	}
	it, err := s.update(claimKey(c), func(it worker.Item[M]) bool {
		return in(it.Status, worker.StatusRunning, worker.StatusCanceling, worker.StatusFinalizing) && it.Attempt == c.Attempt
	}, count)
	if err != nil {
		return worker.Item[M]{}, err
	}
	if it.Status == worker.StatusCanceling || it.Failures < maxErrors {
		return it, nil
	}
	return s.update(claimKey(c), failable, func(it *worker.Item[M]) { it.Status, it.FinishedAt = worker.StatusFailed, now })
}

// Checkpoint saves progress, extends the lease and returns the status.
func (s *Store[M]) Checkpoint(_ context.Context, c worker.Claim, p worker.Progress, lease time.Duration, now time.Time) (worker.Status, error) {
	it, err := s.update(claimKey(c), func(it worker.Item[M]) bool {
		return in(it.Status, worker.StatusRunning, worker.StatusCanceling) && it.Attempt == c.Attempt
	}, func(it *worker.Item[M]) { it.Progress, it.LeaseUntil = p, now.Add(lease) })
	if err != nil {
		return "", err
	}
	return it.Status, nil
}

// Finalize moves a running item to finalizing.
func (s *Store[M]) Finalize(_ context.Context, c worker.Claim, lease time.Duration, now time.Time) error {
	_, err := s.update(claimKey(c), func(it worker.Item[M]) bool {
		return it.Status == worker.StatusRunning && it.Attempt == c.Attempt
	}, func(it *worker.Item[M]) { it.Status, it.LeaseUntil = worker.StatusFinalizing, now.Add(lease) })
	return err
}

// Finish ends a finalizing item as succeeded.
func (s *Store[M]) Finish(_ context.Context, c worker.Claim, result string, now time.Time) error {
	_, err := s.update(claimKey(c), func(it worker.Item[M]) bool {
		return it.Status == worker.StatusFinalizing && it.Attempt == c.Attempt
	}, func(it *worker.Item[M]) {
		it.Status, it.Result, it.FinishedAt = worker.StatusSucceeded, result, now
	})
	return err
}

// MarkCanceled ends a canceling item as canceled.
func (s *Store[M]) MarkCanceled(_ context.Context, c worker.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it worker.Item[M]) bool {
		return it.Status == worker.StatusCanceling && it.Attempt == c.Attempt
	}, func(it *worker.Item[M]) { it.Status, it.FinishedAt = worker.StatusCanceled, now })
	return err
}

// Cancel cancels a job. A job not taken yet gets a canceled item, so a later take fails with
// ErrExists; its message is the codec's Restore of the key with empty fields. A running job becomes canceling and its handler or the
// next receive ends it. Other statuses are returned as they are.
func (s *Store[M]) Cancel(_ context.Context, partition, jobID string, now time.Time) (worker.Status, error) {
	if err := worker.ValidateKey(partition, jobID); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k := key{partition, jobID}
	it, ok := s.rows[k]
	if !ok {
		m, err := s.codec.Restore(worker.Ref{Partition: partition, ID: jobID}, nil, nil)
		if err != nil {
			return "", fmt.Errorf("memstore: can't decode the message: %w", err)
		}
		s.rows[k] = worker.Item[M]{Message: m, Status: worker.StatusCanceled, CreatedAt: now, FinishedAt: now}
		return worker.StatusCanceled, nil
	}
	if it.Status != worker.StatusRunning {
		return it.Status, nil
	}
	it.Status = worker.StatusCanceling
	s.rows[k] = it
	return worker.StatusCanceling, nil
}
