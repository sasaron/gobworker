package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/telemetry"
)

type panicError struct{ cause string }

func (e *panicError) Error() string { return "gobworker: panicked (" + e.cause + ")" }

// invoke runs fn, a job handler or a subscriber, and returns a panic as an error.
//
//declscope:shared
func invoke(ctx context.Context, logger *slog.Logger, fn func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			cause, stack := job.PanicCause(p)
			logger.ErrorContext(ctx, "handler panicked", "cause_type", fmt.Sprintf("%T", cause), "stack", string(stack))
			err = &panicError{cause: fmt.Sprintf("%T", cause)}
		}
	}()
	return fn()
}

//declscope:shared
func failureOf(err error, otherwise string) string {
	if _, ok := errors.AsType[*panicError](err); ok {
		return telemetry.FailPanic
	}
	return otherwise
}
