package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// rerunEnv is what Rerun takes from the loop.
type rerunEnv[M Message] struct {
	Service  string
	Config   config[M]
	RunCodec RunCodec[M]
	Store    Store[M]
	Dispatch func(ctx context.Context, m M) error
	Logger   *slog.Logger
	Timeout  time.Duration
}

// Rerun sends a failed job again as a new job whose ID derives from the failed one, with the same
// message otherwise. Only failed jobs of Rerunnable kinds are rerun: a job that is not terminal would
// run alongside, and a succeeded or canceled one would have its result written again. A job ID
// without an item has no payload to rerun.
func (l *Loop[M]) Rerun(ctx context.Context, partition, jobID string) error {
	return rerun(ctx, rerunEnv[M]{
		Service: l.service, Config: config[M]{Queues: l.deps.Queues}, RunCodec: l.deps.RunCodec,
		Store: l.store, Dispatch: l.dispatch, Logger: l.logger, Timeout: l.opts.CallTimeout,
	}, partition, jobID)
}

func rerun[M Message](ctx context.Context, e rerunEnv[M], partition, jobID string) error {
	if e.RunCodec == nil {
		return errors.New("gobworker: missing rerun dependencies")
	}
	if err := ValidateKey(partition, jobID); err != nil {
		return err
	}
	logger := e.Logger
	get := func(partition, jobID string) (Item[M], error) {
		gctx, cancel := context.WithTimeout(ctx, e.Timeout)
		defer cancel()
		return e.Store.Get(gctx, partition, jobID)
	}
	it, err := get(partition, jobID)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("gobworker: job %s has no item", jobID)
	}
	if err != nil {
		return err
	}
	if it.Status != StatusFailed {
		return fmt.Errorf("gobworker: job %s is %s, not failed", jobID, it.Status)
	}
	kind := it.Message.JobRef().Kind
	spec, ok := e.Config.spec(kind)
	if !ok || !spec.Rerunnable {
		return fmt.Errorf("gobworker: kind %s is not rerunnable", kind)
	}
	m := e.RunCodec.Rerun(it.Message, e.Service)
	ref := m.JobRef()
	switch _, err := get(ref.Partition, ref.ID); {
	case err == nil:
		return fmt.Errorf("gobworker: job %s was already rerun as job %s", jobID, ref.ID)
	case !errors.Is(err, ErrNotFound):
		return err
	}
	if err := call(ctx, e.Timeout, func(ctx context.Context) error { return e.Dispatch(ctx, m) }); err != nil {
		return fmt.Errorf("gobworker: can't rerun job %s: %w", jobID, err)
	}
	logger.InfoContext(ctx, "reran a failed job", "job_id", jobID, "rerun_job_id", ref.ID, "kind", ref.Kind)
	return nil
}
