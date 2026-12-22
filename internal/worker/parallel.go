package worker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
)

// unitPanic carries a unit's panic to the goroutine that called Parallel, with the unit's stack.
type unitPanic struct {
	value any
	stack []byte
}

func (p *unitPanic) Error() string { return fmt.Sprintf("%v\n\n%s", p.value, p.stack) }

func catch(fn func() error) (err error) {
	defer func() {
		switch p := recover().(type) {
		case nil:
		case *unitPanic:
			// A nested Parallel raised it, with the stack of its unit.
			err = p
		default:
			err = &unitPanic{value: p, stack: debug.Stack()}
		}
	}()
	return fn()
}

// PanicCause returns what a recovered p panicked with and the stack it panicked on, which for a unit
// of Parallel is the unit's.
func PanicCause(p any) (cause any, stack []byte) {
	if u, ok := p.(*unitPanic); ok {
		return u.value, u.stack
	}
	return p, debug.Stack()
}

// firstOf keeps the first error, except that a panic replaces an error that is none.
func firstOf(first, err error) error {
	_, was := errors.AsType[*unitPanic](first)
	if _, is := errors.AsType[*unitPanic](err); first == nil || (is && !was) {
		return err
	}
	return first
}

// Parallel runs fn for i from 0 to n-1, at most limit at a time; limit is at least 1. After an error or
// the stop signal it starts no new i, waits for the running ones and returns the first error.
// A panic in fn or done is raised again from Parallel, wrapped with its stack, once the running ones have ended.
// done runs after each i with the number finished so far, one call at a time; its error counts as fn's.
func (t *Task[M]) Parallel(ctx context.Context, limit, n int, fn func(ctx context.Context, i int) error, done func(ctx context.Context, finished int) error) error {
	if limit < 1 {
		return fmt.Errorf("gobworker: parallel limit %d is below 1", limit)
	}
	var (
		mu       sync.Mutex
		first    error
		finished int
		wg       sync.WaitGroup
	)
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		first = firstOf(first, err)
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
			if err := catch(func() error { return fn(ctx, i) }); err != nil {
				fail(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			finished++
			if first == nil {
				first = catch(func() error { return done(ctx, finished) })
			}
		})
	}
	wg.Wait()
	if p, ok := errors.AsType[*unitPanic](first); ok {
		panic(p)
	}
	return first
}
