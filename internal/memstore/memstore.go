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

	"github.com/sasaron/gobworker/internal/job"
)

type key struct{ partition, jobID string }

// Store is an in-memory worker.Store. It is safe for concurrent use.
type Store[M job.Message] struct {
	mu    sync.Mutex
	codec job.ItemCodec[M]
	rows  map[key]job.Item[M]
}

// New passes messages through codec on take, as a persistent store would.
func New[M job.Message](codec job.ItemCodec[M]) *Store[M] {
	return &Store[M]{codec: codec, rows: map[key]job.Item[M]{}}
}

func keyOf[M job.Message](it job.Item[M]) key {
	ref := it.Message.JobRef()
	return key{ref.Partition, ref.ID}
}

// Put writes it as is, for setting up a state.
func (s *Store[M]) Put(it job.Item[M]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[keyOf(it)] = it
}

// Take creates a running item.
func (s *Store[M]) Take(_ context.Context, service string, m M, lease time.Duration, now time.Time) (job.Item[M], error) {
	ref := m.JobRef()
	if err := job.ValidateKey(ref.Partition, ref.ID); err != nil {
		return job.Item[M]{}, err
	}
	meta, payload, err := s.codec.Fields(m)
	if err != nil {
		return job.Item[M]{}, fmt.Errorf("memstore: can't encode the message: %w", err)
	}
	if m, err = s.codec.Restore(ref, meta, payload); err != nil {
		return job.Item[M]{}, fmt.Errorf("memstore: can't decode the message: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	it := job.Item[M]{Message: m, Service: service, Status: job.StatusRunning, CreatedAt: now, LeaseUntil: now.Add(lease), Attempt: 1}
	k := keyOf(it)
	if _, ok := s.rows[k]; ok {
		return job.Item[M]{}, job.ErrExists
	}
	s.rows[k] = it
	return it, nil
}

// Get returns the item, or ErrNotFound.
func (s *Store[M]) Get(_ context.Context, partition, jobID string) (job.Item[M], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.rows[key{partition, jobID}]
	if !ok {
		return job.Item[M]{}, job.ErrNotFound
	}
	return it, nil
}

// Failed yields the jobs service took that failed at or after since, newest first.
func (s *Store[M]) Failed(_ context.Context, service string, since time.Time) iter.Seq2[job.Item[M], error] {
	s.mu.Lock()
	var failed []job.Item[M]
	for _, it := range s.rows {
		if it.Service == service && it.Status == job.StatusFailed && !it.FinishedAt.Before(since) {
			failed = append(failed, it)
		}
	}
	s.mu.Unlock()
	slices.SortFunc(failed, func(a, b job.Item[M]) int { return cmp.Compare(b.FinishedAt.UnixNano(), a.FinishedAt.UnixNano()) })
	return func(yield func(job.Item[M], error) bool) {
		for _, it := range failed {
			if !yield(it, nil) {
				return
			}
		}
	}
}

type conflictError struct{ status job.Status }

func (c *conflictError) Error() string {
	return fmt.Sprintf("%v: %s", job.ErrConflict, c.status)
}
func (c *conflictError) Is(target error) bool { return target == job.ErrConflict }

// update applies fn when the item exists and cond holds.
func (s *Store[M]) update(k key, cond func(job.Item[M]) bool, fn func(*job.Item[M])) (job.Item[M], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.rows[k]
	if !ok {
		return job.Item[M]{}, job.ErrNotFound
	}
	if !cond(it) {
		return job.Item[M]{}, &conflictError{status: it.Status}
	}
	fn(&it)
	s.rows[k] = it
	return it, nil
}

func claimKey(c job.Claim) key { return key{c.Partition, c.JobID} }

func in(st job.Status, ss ...job.Status) bool { return slices.Contains(ss, st) }

// Retake takes an item whose lease has expired, counting a failure when countFailure is set.
func (s *Store[M]) Retake(_ context.Context, seen job.Item[M], countFailure bool, maxErrors int, lease time.Duration, now time.Time) (job.Item[M], error) {
	failures := seen.Failures
	if countFailure {
		failures++
	}
	return s.update(keyOf(seen), func(it job.Item[M]) bool {
		return in(it.Status, job.StatusRunning, job.StatusFinalizing) && it.Attempt == seen.Attempt && it.Failures == seen.Failures && it.LeaseUntil.Before(now)
	}, func(it *job.Item[M]) {
		it.Failures = failures
		if failures >= maxErrors {
			it.Status, it.FinishedAt = job.StatusFailed, now
			if countFailure {
				it.FailureReason = job.LeaseExpiredReason
			}
			return
		}
		it.Attempt = seen.Attempt + 1
		it.LeaseUntil = now.Add(lease)
		it.Status = job.StatusRunning
	})
}

// CancelExpired ends a canceling item whose lease has expired.
func (s *Store[M]) CancelExpired(_ context.Context, c job.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it job.Item[M]) bool {
		return it.Status == job.StatusCanceling && it.Attempt == c.Attempt && it.LeaseUntil.Before(now)
	}, func(it *job.Item[M]) { it.Status, it.FinishedAt = job.StatusCanceled, now })
	return err
}

// Release gives up the lease of a running item so another take can start at once.
func (s *Store[M]) Release(_ context.Context, c job.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it job.Item[M]) bool {
		return in(it.Status, job.StatusRunning, job.StatusCanceling, job.StatusFinalizing) && it.Attempt == c.Attempt
	}, func(it *job.Item[M]) { it.ReleasedAttempt, it.LeaseUntil = c.Attempt, now })
	return err
}

// Fail records a failure; it fails the job when permanent or at maxErrors. A second Fail of one
// attempt returns the item as the first left it.
func (s *Store[M]) Fail(ctx context.Context, c job.Claim, reason string, permanent bool, maxErrors int, now time.Time) (job.Item[M], error) {
	if it, err := s.Get(ctx, c.Partition, c.JobID); err == nil && it.Attempt == c.Attempt && it.FailureAttempt == c.Attempt {
		return it, nil
	}
	count := func(it *job.Item[M]) {
		it.Failures++
		it.FailureAttempt, it.FailureReason, it.LeaseUntil = c.Attempt, reason, now
	}
	failable := func(it job.Item[M]) bool {
		return in(it.Status, job.StatusRunning, job.StatusFinalizing) && it.Attempt == c.Attempt
	}
	if permanent {
		it, err := s.update(claimKey(c), failable, func(it *job.Item[M]) {
			count(it)
			it.Status, it.FinishedAt = job.StatusFailed, now
		})
		if cerr, ok := errors.AsType[*conflictError](err); !ok || cerr.status != job.StatusCanceling {
			return it, err
		}
	}
	it, err := s.update(claimKey(c), func(it job.Item[M]) bool {
		return in(it.Status, job.StatusRunning, job.StatusCanceling, job.StatusFinalizing) && it.Attempt == c.Attempt
	}, count)
	if err != nil {
		return job.Item[M]{}, err
	}
	if it.Status == job.StatusCanceling || it.Failures < maxErrors {
		return it, nil
	}
	return s.update(claimKey(c), failable, func(it *job.Item[M]) { it.Status, it.FinishedAt = job.StatusFailed, now })
}

// Checkpoint saves progress, extends the lease and returns the status.
func (s *Store[M]) Checkpoint(_ context.Context, c job.Claim, p job.Progress, lease time.Duration, now time.Time) (job.Status, error) {
	it, err := s.update(claimKey(c), func(it job.Item[M]) bool {
		return in(it.Status, job.StatusRunning, job.StatusCanceling) && it.Attempt == c.Attempt
	}, func(it *job.Item[M]) { it.Progress, it.LeaseUntil = p, now.Add(lease) })
	if err != nil {
		return "", err
	}
	return it.Status, nil
}

// Finalize moves a running item to finalizing.
func (s *Store[M]) Finalize(_ context.Context, c job.Claim, lease time.Duration, now time.Time) error {
	_, err := s.update(claimKey(c), func(it job.Item[M]) bool {
		return it.Status == job.StatusRunning && it.Attempt == c.Attempt
	}, func(it *job.Item[M]) { it.Status, it.LeaseUntil = job.StatusFinalizing, now.Add(lease) })
	return err
}

// Finish ends a finalizing item as succeeded.
func (s *Store[M]) Finish(_ context.Context, c job.Claim, result string, now time.Time) error {
	_, err := s.update(claimKey(c), func(it job.Item[M]) bool {
		return it.Status == job.StatusFinalizing && it.Attempt == c.Attempt
	}, func(it *job.Item[M]) {
		it.Status, it.Result, it.FinishedAt = job.StatusSucceeded, result, now
	})
	return err
}

// MarkCanceled ends a canceling item as canceled.
func (s *Store[M]) MarkCanceled(_ context.Context, c job.Claim, now time.Time) error {
	_, err := s.update(claimKey(c), func(it job.Item[M]) bool {
		return it.Status == job.StatusCanceling && it.Attempt == c.Attempt
	}, func(it *job.Item[M]) { it.Status, it.FinishedAt = job.StatusCanceled, now })
	return err
}

// Cancel cancels a job. A job not taken yet gets a canceled item, so a later take fails with
// ErrExists; its message is the codec's Restore of the key with empty fields. A running job becomes canceling and its handler or the
// next receive ends it. Other statuses are returned as they are.
func (s *Store[M]) Cancel(_ context.Context, partition, jobID string, now time.Time) (job.Status, error) {
	if err := job.ValidateKey(partition, jobID); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k := key{partition, jobID}
	it, ok := s.rows[k]
	if !ok {
		m, err := s.codec.Restore(job.Ref{Partition: partition, ID: jobID}, nil, nil)
		if err != nil {
			return "", fmt.Errorf("memstore: can't decode the message: %w", err)
		}
		s.rows[k] = job.Item[M]{Message: m, Status: job.StatusCanceled, CreatedAt: now, FinishedAt: now}
		return job.StatusCanceled, nil
	}
	if it.Status != job.StatusRunning {
		return it.Status, nil
	}
	it.Status = job.StatusCanceling
	s.rows[k] = it
	return job.StatusCanceling, nil
}
