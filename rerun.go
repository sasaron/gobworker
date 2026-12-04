package gobworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

// RerunEnv is what Rerun needs.
type RerunEnv[M Message] struct {
	// Service is passed to IDs and Codec.Encode.
	Service string
	// Registry tells which kinds are rerunnable.
	Registry *Registry[M]
	// Codec writes the new job.
	Codec Codec[M]
	// RunCodec builds the new job.
	RunCodec RunCodec[M]
	// IDs derives the new job's ID.
	IDs IDs
	// Store is read for the failed job and the rerun.
	Store Getter[M]
	// Queue opens the queue, only after every check passes, so a refused rerun touches no queue. Store
	// and queue calls take DefaultCallTimeout.
	Queue func(ctx context.Context) (Sender, error)
	// Logger is slog.Default() when nil.
	Logger *slog.Logger
}

// Rerun sends a failed job again as a new job whose ID derives from the failed one, with the same
// message otherwise. Only failed jobs of Rerunnable kinds are rerun: a job that is not terminal would
// run alongside, and a succeeded or canceled one would have its result written again. A job ID
// without an item has no payload to rerun.
func Rerun[M Message](ctx context.Context, e RerunEnv[M], partition, jobID string) error {
	if e.Service == "" || e.Registry == nil || e.Codec == nil || e.RunCodec == nil || e.IDs == nil || e.Store == nil || e.Queue == nil {
		return errors.New("gobworker: missing rerun dependencies")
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
	spec, ok := e.Registry.jobs[kind]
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
	body, err := e.Codec.Encode(e.Service, m)
	if err != nil {
		return err
	}
	sctx, cancel := context.WithTimeout(ctx, DefaultCallTimeout)
	defer cancel()
	q, err := e.Queue(sctx)
	if err != nil {
		return fmt.Errorf("gobworker: can't open the queue to rerun job %s: %w", jobID, err)
	}
	if err := q.Send(sctx, body, 0); err != nil {
		return fmt.Errorf("gobworker: can't rerun job %s: %w", jobID, err)
	}
	logger.InfoContext(ctx, "reran a failed job", "job_id", jobID, "rerun_job_id", ref.ID, "kind", ref.Kind)
	return nil
}
