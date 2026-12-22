package worker

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/registry"
	"github.com/sasaron/gobworker/internal/telemetry"
)

// env is what the files of the loop share: the dependencies with their defaults filled.
//
//declscope:shared
type env[M job.Message] struct {
	service  string
	config   registry.Config[M]
	store    job.Store[M]
	codec    job.Codec[M]
	runCodec job.RunCodec[M]
	dispatch func(ctx context.Context, m M) error
	now      func() time.Time
	logger   *slog.Logger
	rand     func() float64
	opts     job.Options
	names    telemetry.Names
	tracer   trace.Tracer
	// metrics is a named field: embedded, its exported fields would show on the public Loop.
	metrics    telemetry.Instruments
	protection *protection
}

// jitter spreads d by 10% either way.
//
//declscope:shared
func (e *env[M]) jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.9 + 0.2*e.rand()))
}

// markJob sends a short span at once.
//
//declscope:shared
func (e *env[M]) markJob(ctx context.Context, name, flag string, m M) {
	attrs := append([]attribute.KeyValue{attribute.String(e.names.Service, e.service), attribute.Bool(flag, true)}, e.jobAttrs(m.JobRef())...)
	_, span := e.tracer.Start(ctx, name, trace.WithAttributes(append(attrs, e.codec.Attributes(m)...)...))
	span.End()
}

// jobAttrs are the span attributes that identify a job.
//
//declscope:shared
func (e *env[M]) jobAttrs(ref job.Ref) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String(e.names.JobKind, ref.Kind), attribute.String(e.names.JobID, ref.ID)}
}
