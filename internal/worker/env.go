package worker

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// env is what the files of the loop share: the dependencies with their defaults filled.
type env[M Message] struct {
	service  string
	config   Config[M]
	store    Store[M]
	codec    Codec[M]
	runCodec RunCodec[M]
	dispatch func(ctx context.Context, m M) error
	now      func() time.Time
	logger   *slog.Logger
	rand     func() float64
	opts     Options
	names    Names
	tracer   trace.Tracer
	// metrics is a named field: embedded, its exported fields would show on the public Loop.
	metrics    Instruments
	protection *protection
}

// jitter spreads d by 10% either way.
func (e *env[M]) jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.9 + 0.2*e.rand()))
}
