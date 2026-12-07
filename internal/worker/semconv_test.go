package worker_test

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/sasaron/gobworker/internal/memqueue"
	"github.com/sasaron/gobworker/internal/worker"
)

func oneJob(t *testing.T, semconv bool, h func(context.Context, *worker.Task[msg]) error) {
	t.Helper()
	f := observed(t, worker.Options{Semconv: semconv}, jobBody(t, message()))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: h})
	f.once(t.Context(), 1)
}

func onlySpan(t *testing.T, sr *tracetest.SpanRecorder) sdktrace.ReadOnlySpan {
	t.Helper()
	spans := sr.Ended()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	return spans[0]
}

func metricNames(t *testing.T, reader *sdkmetric.ManualReader) []string {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	var names []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			names = append(names, m.Name)
		}
	}
	slices.Sort(names)
	return names
}

func TestLoop_SemconvOff_EmitsNoConventionNames(t *testing.T) {
	sr, reader := recordSpans(t), readMetrics(t)
	oneJob(t, false, func(context.Context, *worker.Task[msg]) error { return errBoom })

	span := onlySpan(t, sr)
	if span.Name() != "worker.handle" || span.Status().Code != codes.Unset {
		t.Errorf("span = %s with status %v, want worker.handle with no status", span.Name(), span.Status().Code)
	}
	for _, kv := range span.Attributes() {
		if key := string(kv.Key); strings.HasPrefix(key, "messaging.") || key == "error.type" {
			t.Errorf("span has %s", key)
		}
	}
	if got := metricNames(t, reader); !slices.Equal(got, []string{"acme.worker.handle.duration"}) {
		t.Errorf("metrics = %v, want [acme.worker.handle.duration]", got)
	}
}

func TestLoop_SemconvOn_SpanFollowsTheConventions(t *testing.T) {
	sr := recordSpans(t)
	oneJob(t, true, complete)

	span := onlySpan(t, sr)
	if span.Name() != "process jobs" || span.SpanKind() != trace.SpanKindConsumer {
		t.Errorf("span = %s of kind %v, want process jobs of kind consumer", span.Name(), span.SpanKind())
	}
	got := map[string]string{}
	for _, kv := range span.Attributes() {
		if key := string(kv.Key); strings.HasPrefix(key, "messaging.") || key == "error.type" {
			got[key] = kv.Value.AsString()
		}
	}
	want := map[string]string{
		"messaging.system.name": "aws.sqs", "messaging.operation.name": "process", "messaging.operation.type": "process",
		"messaging.destination.name": "jobs", "messaging.message.id": "m-0",
	}
	if !maps.Equal(got, want) {
		t.Errorf("convention attributes = %v, want %v", got, want)
	}
}

func TestLoop_SemconvOn_KeepsTheLibrarysOwnAttributes(t *testing.T) {
	sr := recordSpans(t)
	oneJob(t, true, complete)

	if got := asStrings(spanAttr(sr, "process jobs", "acme.worker.outcome")); !slices.Equal(got, []string{"ack"}) {
		t.Errorf("outcome = %v, want [ack]", got)
	}
}

func TestLoop_SemconvOnAndFailure_SetsErrorTypeAndStatus(t *testing.T) {
	sr := recordSpans(t)
	oneJob(t, true, func(context.Context, *worker.Task[msg]) error { return errBoom })

	span := onlySpan(t, sr)
	if got := asStrings(spanAttr(sr, "process jobs", "error.type")); !slices.Equal(got, []string{"handler"}) {
		t.Errorf("error.type = %v, want [handler]", got)
	}
	if got := span.Status(); got.Code != codes.Error || got.Description != "handler" {
		t.Errorf("status = %+v, want Error with the description handler", got)
	}
}

func TestLoop_SemconvOnAndHandled_SetsNoErrorType(t *testing.T) {
	sr := recordSpans(t)
	oneJob(t, true, complete)

	if got := spanAttr(sr, "process jobs", "error.type"); len(got) != 0 || onlySpan(t, sr).Status().Code != codes.Unset {
		t.Errorf("error.type = %v with status %v, want neither", got, onlySpan(t, sr).Status().Code)
	}
}

func TestLoop_SemconvOn_RecordsProcessDuration(t *testing.T) {
	reader := readMetrics(t)
	f := observed(t, worker.Options{Semconv: true}, jobBody(t, message()))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: slow(f, 3*time.Second)})

	f.once(t.Context(), 1)
	got := histogram(t, reader, "messaging.process.duration")
	want := point{
		attrs: map[string]string{"messaging.operation.name": "process", "messaging.system.name": "aws.sqs", "messaging.destination.name": "jobs"},
		count: 1, sum: 3, unit: "s",
		bounds: []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10},
	}
	if len(got) != 1 || !maps.Equal(got[0].attrs, want.attrs) || got[0].count != want.count || got[0].sum != want.sum ||
		got[0].unit != want.unit || !slices.Equal(got[0].bounds, want.bounds) {
		t.Errorf("process duration = %+v, want %+v", got, want)
	}
}

func TestLoop_SemconvOnAndFailure_ProcessDurationHasErrorType(t *testing.T) {
	reader := readMetrics(t)
	oneJob(t, true, func(context.Context, *worker.Task[msg]) error { return errBoom })

	if got := histogram(t, reader, "messaging.process.duration"); len(got) != 1 || got[0].attrs["error.type"] != "handler" {
		t.Errorf("process duration = %+v, want error.type handler", got)
	}
}

func TestLoop_SemconvOn_CountsTheConsumedMessage(t *testing.T) {
	reader := readMetrics(t)
	oneJob(t, true, complete)

	for key, want := range map[string]string{
		"messaging.operation.name": "process", "messaging.system.name": "aws.sqs", "messaging.destination.name": "jobs",
	} {
		if got := sum(t, reader, "messaging.client.consumed.messages", attribute.Key(key)); !maps.Equal(got, map[string]int64{want: 1}) {
			t.Errorf("consumed messages by %s = %v, want map[%s:1]", key, got, want)
		}
	}
}

func TestRun_SemconvOnAndQueueWithoutSystem_Rejected(t *testing.T) {
	f := newFixtureWith(t, worker.Options{Semconv: true}, nil)
	f.deps.OpenQueue = func(context.Context, string) (worker.Queue, error) {
		return memqueue.New(memqueue.Options{Limits: worker.QueueLimits{MaxReceives: 5}}), nil
	}

	_, err := build(t.Context(), f.deps)
	want := "gobworker: queue jobs: the queue reports no messaging system, which Options.Semconv needs"
	if err == nil || err.Error() != want {
		t.Errorf("Run() error = %v, want %s", err, want)
	}
}
