package gobworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

// RerunEnv is what Rerun needs.
type RerunEnv[M Message] struct {
	// Service is passed to IDs. Dispatcher encodes the job under its own service.
	Service string
	// Config is the loop's: its registries tell which kinds are rerunnable.
	Config Config[M]
	// RunCodec builds the new job.
	RunCodec RunCodec[M]
	// IDs derives the new job's ID.
	IDs IDs
	// Store is read for the failed job and the rerun.
	Store Getter[M]
	// Dispatcher sends the new job, only after every check passes, so a refused rerun touches no
	// queue. NewDispatcher on the loop's Config sends it to the queue of its kind. Store and
	// Dispatcher calls take DefaultCallTimeout.
	Dispatcher Dispatcher[M]
	// Logger is slog.Default() when nil.
	Logger *slog.Logger
}

// Rerun sends a failed job again as a new job whose ID derives from the failed one, with the same
// message otherwise. Only failed jobs of Rerunnable kinds are rerun: a job that is not terminal would
// run alongside, and a succeeded or canceled one would have its result written again. A job ID
// without an item has no payload to rerun.
func Rerun[M Message](ctx context.Context, e RerunEnv[M], partition, jobID string) error {
	if e.Service == "" || len(e.Config.Queues) == 0 || e.RunCodec == nil || e.IDs == nil || e.Store == nil || e.Dispatcher == nil {
		return errors.New("gobworker: missing rerun dependencies")
	}
	if err := e.Config.Validate(); err != nil {
		return err
	}
	if err := ValidateKey(partition, jobID); err != nil {
		return err
	}
	logger := orLogger(e.Logger)
	get := func(partition, jobID string) (Item[M], error) {
		gctx, cancel := context.WithTimeout(ctx, DefaultCallTimeout)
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
	m := e.RunCodec.Rerun(it.Message, e.IDs.Rerun(e.Service, jobID))
	ref := m.JobRef()
	switch _, err := get(ref.Partition, ref.ID); {
	case err == nil:
		return fmt.Errorf("gobworker: job %s was already rerun as job %s", jobID, ref.ID)
	case !errors.Is(err, ErrNotFound):
		return err
	}
	if err := call(ctx, DefaultCallTimeout, func(ctx context.Context) error { return e.Dispatcher.Dispatch(ctx, m) }); err != nil {
		return fmt.Errorf("gobworker: can't rerun job %s: %w", jobID, err)
	}
	logger.InfoContext(ctx, "reran a failed job", "job_id", jobID, "rerun_job_id", ref.ID, "kind", ref.Kind)
	return nil
}
