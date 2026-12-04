package gobworker

import (
	"context"
	"sync"
)

// Parallel runs fn for i from 0 to n-1, at most limit at a time; limit is at least 1. After an error or
// the stop signal it starts no new i, waits for the running ones and returns the first error.
// done runs after each i with the number finished so far, one call at a time; its error counts as fn's.
func Parallel[M Message](ctx context.Context, t *Task[M], limit, n int, fn func(ctx context.Context, i int) error, done func(ctx context.Context, finished int) error) error {
	var (
		mu       sync.Mutex
		first    error
		finished int
		wg       sync.WaitGroup
	)
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if first == nil {
			first = err
		}
	}
	failed := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return first != nil
	}
	slots := make(chan struct{}, limit)
	for i := range n {
		if failed() {
			break
		}
		select {
		case <-t.Stopping():
			fail(ErrReleased)
		case <-ctx.Done():
			fail(ctx.Err())
		case slots <- struct{}{}:
			// The select may pick a slot freed after the signal closed; check the signal again.
			select {
			case <-t.Stopping():
				<-slots
				fail(ErrReleased)
			default:
			}
		}
		if failed() {
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := fn(ctx, i); err != nil {
				fail(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			finished++
			if first == nil {
				if err := done(ctx, finished); err != nil {
					first = err
				}
			}
		})
	}
	wg.Wait()
	return first
}
