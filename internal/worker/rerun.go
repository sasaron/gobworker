package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/registry"
)

// rerunEnv is what Rerun takes from the loop.
type rerunEnv[M job.Message] struct {
	Service  string
	Config   registry.Config[M]
	RunCodec job.RunCodec[M]
	Store    job.Store[M]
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
		Service: l.service, Config: l.config, RunCodec: l.runCodec,
		Store: l.store, Dispatch: l.dispatch, Logger: l.logger, Timeout: l.opts.CallTimeout,
	}, partition, jobID)
}

func rerun[M job.Message](ctx context.Context, e rerunEnv[M], partition, jobID string) error {
	if e.RunCodec == nil {
		return errors.New("gobworker: missing rerun dependencies")
	}
	if err := job.ValidateKey(partition, jobID); err != nil {
		return err
	}
	logger := e.Logger
	get := func(partition, jobID string) (job.Item[M], error) {
		gctx, cancel := context.WithTimeout(ctx, e.Timeout)
		defer cancel()
		return e.Store.Get(gctx, partition, jobID)
	}
	it, err := get(partition, jobID)
	if errors.Is(err, job.ErrNotFound) {
		return fmt.Errorf("gobworker: job %s has no item", jobID)
	}
	if err != nil {
		return err
	}
	if it.Status != job.StatusFailed {
		return fmt.Errorf("gobworker: job %s is %s, not failed", jobID, it.Status)
	}
	kind := it.Message.JobRef().Kind
	spec, ok := e.Config.Spec(kind)
	if !ok || !spec.Rerunnable {
		return fmt.Errorf("gobworker: kind %s is not rerunnable", kind)
	}
	m := e.RunCodec.Rerun(it.Message, e.Service)
	ref := m.JobRef()
	switch _, err := get(ref.Partition, ref.ID); {
	case err == nil:
		return fmt.Errorf("gobworker: job %s was already rerun as job %s", jobID, ref.ID)
	case !errors.Is(err, job.ErrNotFound):
		return err
	}
	if err := registry.CallWithin(ctx, e.Timeout, func(ctx context.Context) error { return e.Dispatch(ctx, m) }); err != nil {
		return fmt.Errorf("gobworker: can't rerun job %s: %w", jobID, err)
	}
	logger.InfoContext(ctx, "reran a failed job", "job_id", jobID, "rerun_job_id", ref.ID, "kind", ref.Kind)
	return nil
}
