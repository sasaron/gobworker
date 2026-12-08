package worker_test

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/sasaron/gobworker/internal/worker"
)

// The loop makes its instruments from the global providers when built, so these tests aren't
// parallel and swap the providers before building the loop.

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	sr := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return sr
}

func readMetrics(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(prev) })
	return reader
}

// observed is a fixture under the prefix "acme", so the names below are checked as literals.
func observed(t *testing.T, opts worker.Options, bodies ...string) *fixture {
	t.Helper()
	opts.Prefix = "acme"
	return newFixtureWith(t, opts, nil, bodies...)
}

// sum adds the counter's points by the value of attribute by.
func sum(t *testing.T, reader *sdkmetric.ManualReader, name string, by attribute.Key) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s data = %T, want an int64 sum", name, m.Data)
			}
			for _, dp := range data.DataPoints {
				v, _ := dp.Attributes.Value(by)
				got[v.AsString()] += dp.Value
			}
		}
	}
	return got
}

// spanAttr returns, in order, the values of key on spans named name.
func spanAttr(sr *tracetest.SpanRecorder, name string, key attribute.Key) []attribute.Value {
	var vs []attribute.Value
	for _, s := range sr.Ended() {
		if s.Name() != name {
			continue
		}
		for _, kv := range s.Attributes() {
			if kv.Key == key {
				vs = append(vs, kv.Value)
			}
		}
	}
	return vs
}

func asStrings(vs []attribute.Value) []string {
	var out []string
	for _, v := range vs {
		out = append(out, v.AsString())
	}
	return out
}

// Alarms and log metric filters read the span names, attribute names and values and the counter
// names, so all of them are fixed here as literals.
func TestLoop_ObservedNames_Fixed(t *testing.T) {
	t.Run("handle span", func(t *testing.T) {
		sr := recordSpans(t)
		f := observed(t, worker.Options{}, eventBody(t, "item.created", "a"), eventBody(t, "item.created", "later"),
			eventBody(t, "item.created", "fail"), `{"Type":"Notification","Message":"{}"}`)
		f.queue.counts["m-2"] = 6
		_ = f.reg.Subscribe("item.created", func(_ context.Context, v any) (time.Duration, error) {
			switch _, s, _ := itemName(v); s {
			case "later":
				return time.Second, nil
			case "fail":
				return 0, errBoom
			}
			return 0, nil
		})

		f.once(t.Context(), 4)
		if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.outcome")); !slices.Equal(got, []string{"ack", "requeue", "retry", "keep"}) {
			t.Errorf("outcomes = %v, want [ack requeue retry keep]", got)
		}
		if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.service")); len(got) != 4 || got[0] != service {
			t.Errorf("services = %v", got)
		}
		if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.queue")); !slices.Equal(got, []string{"jobs", "jobs", "jobs", "jobs"}) {
			t.Errorf("queues = %v, want jobs for each message", got)
		}
		if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.event_type")); !slices.Equal(got, []string{"item.created", "item.created", "item.created"}) {
			t.Errorf("event types = %v", got)
		}
		if counts := spanAttr(sr, "worker.handle", "acme.worker.receive_count"); len(counts) != 4 || counts[2].Type() != attribute.INT64 || counts[2].AsInt64() != 6 {
			t.Errorf("receive counts = %v", counts)
		}
	})

	t.Run("job span", func(t *testing.T) {
		sr := recordSpans(t)
		m := message()
		f := observed(t, worker.Options{}, jobBody(t, m))
		f.store.Put(worker.Item[msg]{Message: m, Status: worker.StatusRunning, LeaseUntil: t0.Add(-time.Second), Attempt: 1, ReleasedAttempt: 1, Failures: worker.DefaultMaxErrors - 1})
		_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error { return errBoom }})

		f.once(t.Context(), 1)
		for key, want := range map[attribute.Key]string{"acme.job.kind": "import", "acme.job.id": "job-1", "acme.job.status": "failed"} {
			if got := asStrings(spanAttr(sr, "worker.handle", key)); !slices.Equal(got, []string{want}) {
				t.Errorf("handle span %s = %v, want [%s]", key, got, want)
			}
		}
	})

	t.Run("lease expired span", func(t *testing.T) {
		sr := recordSpans(t)
		m := message()
		f := observed(t, worker.Options{}, jobBody(t, m))
		f.store.Put(worker.Item[msg]{Message: m, Status: worker.StatusRunning, LeaseUntil: t0.Add(-time.Second), Attempt: 1})
		_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete})

		f.once(t.Context(), 1)
		for key, want := range map[attribute.Key]string{"acme.worker.service": service, "acme.job.kind": "import", "acme.job.id": "job-1", "tenant": "TENANT#t-1"} {
			if got := asStrings(spanAttr(sr, "worker.job.lease_expired", key)); !slices.Equal(got, []string{want}) {
				t.Errorf("lease_expired span %s = %v, want [%s]", key, got, want)
			}
		}
		if got := spanAttr(sr, "worker.job.lease_expired", "acme.job.lease_expired"); len(got) != 1 || got[0].Type() != attribute.BOOL || !got[0].AsBool() {
			t.Errorf("lease_expired flag = %v, want [true]", got)
		}
	})

	t.Run("overdue span", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sr := recordSpans(t)
			const hb = 10 * time.Millisecond
			m := message()
			f := observed(t, worker.Options{Heartbeat: hb}, jobBody(t, m))
			_ = f.reg.AddJob("import", worker.Spec[msg]{Timeout: time.Hour, Handler: func(context.Context, *worker.Task[msg]) error {
				later := t0.Add(2 * time.Hour)
				f.clock.set(later)
				f.store.edit(m, func(it *worker.Item[msg]) { it.LeaseUntil = later.Add(worker.DefaultLease) })
				time.Sleep(hb + hb/2)
				return worker.ErrReleased
			}})

			f.once(t.Context(), 1)
			if got := spanAttr(sr, "worker.job.overdue", "acme.job.overdue"); len(got) != 1 || got[0].Type() != attribute.BOOL || !got[0].AsBool() {
				t.Errorf("overdue flag = %v, want [true]", got)
			}
			if got := asStrings(spanAttr(sr, "worker.job.overdue", "acme.job.kind")); !slices.Equal(got, []string{"import"}) {
				t.Errorf("overdue kind = %v", got)
			}
		})
	})

	t.Run("counters", func(t *testing.T) {
		reader := readMetrics(t)
		m := message()
		var mismatch map[string]any
		if err := json.Unmarshal([]byte(jobBody(t, m)), &mismatch); err != nil {
			t.Fatal(err)
		}
		mismatch["tenant"] = "TENANT#t-2"
		mismatchBody, err := json.Marshal(mismatch)
		if err != nil {
			t.Fatal(err)
		}
		f := observed(t, worker.Options{}, string(mismatchBody), eventBody(t, "item.created", "a"))
		f.queue.counts["m-1"] = 2
		_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { return 0, nil })

		f.once(t.Context(), 2)
		if got := sum(t, reader, "acme.worker.discarded", "acme.worker.service"); got[service] != 1 {
			t.Errorf("discarded = %v, want 1", got)
		}
		if got := sum(t, reader, "acme.worker.redelivered", "acme.worker.event_type"); !maps.Equal(got, map[string]int64{"item.created": 1}) {
			t.Errorf("redelivered = %v, want map[item.created:1]", got)
		}
	})
}
