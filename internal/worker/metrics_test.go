package worker_test

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/sasaron/gobworker/internal/worker"
)

type point struct {
	attrs  map[string]string
	count  uint64
	sum    float64
	bounds []float64
	unit   string
}

func histogram(t *testing.T, reader *sdkmetric.ManualReader, name string) []point {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	var ps []point
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("%s data = %T, want a float64 histogram", name, m.Data)
			}
			for _, dp := range h.DataPoints {
				p := point{attrs: map[string]string{}, count: dp.Count, sum: dp.Sum, bounds: dp.Bounds, unit: m.Unit}
				for _, kv := range dp.Attributes.ToSlice() {
					p.attrs[string(kv.Key)] = kv.Value.String()
				}
				ps = append(ps, p)
			}
		}
	}
	return ps
}

func slow(f *fixture, d time.Duration) func(context.Context, *worker.Task[msg]) error {
	return func(ctx context.Context, task *worker.Task[msg]) error {
		f.clock.set(t0.Add(d))
		return complete(ctx, task)
	}
}

func TestLoop_JobHandled_RecordsHandleDuration(t *testing.T) {
	reader := readMetrics(t)
	f := observed(t, worker.Options{}, jobBody(t, message()))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: slow(f, 90*time.Second)})

	f.once(t.Context(), 1)
	got := histogram(t, reader, "acme.worker.handle.duration")
	want := point{
		attrs: map[string]string{
			"acme.worker.service": "reports", "acme.worker.queue": "jobs", "acme.worker.event_type": "reports.job",
			"acme.job.kind": "import", "acme.worker.outcome": "ack", "acme.job.status": "succeeded",
		},
		count: 1, sum: 90, unit: "s",
		bounds: []float64{0.01, 0.1, 1, 10, 60, 300, 900, 3600, 10800, 21600, 43200},
	}
	if len(got) != 1 || !maps.Equal(got[0].attrs, want.attrs) || got[0].count != want.count || got[0].sum != want.sum ||
		got[0].unit != want.unit || !slices.Equal(got[0].bounds, want.bounds) {
		t.Errorf("handle duration = %+v, want %+v", got, want)
	}
}

func TestLoop_JobEnded_RecordsJobDuration(t *testing.T) {
	reader := readMetrics(t)
	f := observed(t, worker.Options{}, jobBody(t, message()))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: slow(f, 90*time.Second)})

	f.once(t.Context(), 1)
	got := histogram(t, reader, "acme.job.duration")
	want := point{
		attrs: map[string]string{"acme.worker.service": "reports", "acme.job.kind": "import", "acme.job.status": "succeeded"},
		count: 1, sum: 90, unit: "s",
		bounds: []float64{1, 10, 60, 300, 900, 3600, 10800, 21600, 43200, 86400},
	}
	if len(got) != 1 || !maps.Equal(got[0].attrs, want.attrs) || got[0].count != want.count || got[0].sum != want.sum ||
		got[0].unit != want.unit || !slices.Equal(got[0].bounds, want.bounds) {
		t.Errorf("job duration = %+v, want %+v", got, want)
	}
}

func TestLoop_TakeoverCountsFailure_CountsLeaseExpired(t *testing.T) {
	reader := readMetrics(t)
	m := message()
	f := observed(t, worker.Options{}, jobBody(t, m))
	f.store.Put(worker.Item[msg]{Message: m, Status: worker.StatusRunning, LeaseUntil: t0.Add(-time.Second), Attempt: 1})
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete})

	f.once(t.Context(), 1)
	if got := sum(t, reader, "acme.worker.lease_expired", "acme.job.kind"); !maps.Equal(got, map[string]int64{"import": 1}) {
		t.Errorf("lease_expired = %v, want map[import:1]", got)
	}
}

func TestLoop_OverdueOnTwoHeartbeats_CountsOverdueOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sr, reader := recordSpans(t), readMetrics(t)
		const hb = 10 * time.Millisecond
		m := message()
		f := observed(t, worker.Options{Heartbeat: hb}, jobBody(t, m))
		_ = f.reg.AddJob("import", worker.Spec[msg]{Timeout: time.Hour, Handler: func(context.Context, *worker.Task[msg]) error {
			later := t0.Add(2 * time.Hour)
			f.clock.set(later)
			f.store.edit(m, func(it *worker.Item[msg]) { it.LeaseUntil = later.Add(worker.DefaultLease) })
			<-time.After(2*hb + hb/2)
			return worker.ErrReleased
		}})

		f.once(t.Context(), 1)
		if got := len(spanAttr(sr, "worker.job.overdue", "acme.job.overdue")); got != 2 {
			t.Fatalf("overdue spans = %d, want 2", got)
		}
		if got := sum(t, reader, "acme.worker.overdue", "acme.job.kind"); !maps.Equal(got, map[string]int64{"import": 1}) {
			t.Errorf("overdue = %v, want map[import:1]", got)
		}
	})
}

func mismatched(t *testing.T) string {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal([]byte(jobBody(t, message())), &body); err != nil {
		t.Fatal(err)
	}
	body["tenant"] = "TENANT#t-2"
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestLoop_Failure_SetsErrorAndOutcome(t *testing.T) {
	job := func(h func(context.Context, *worker.Task[msg]) error) func(*testing.T, *fixture) {
		return func(_ *testing.T, f *fixture) { _ = f.reg.AddJob("import", worker.Spec[msg]{Handler: h}) }
	}
	event, invalid := eventBody(t, "item.created", "a"), mismatched(t)
	for name, tc := range map[string]struct {
		body    string
		arrange func(*testing.T, *fixture)
		outcome string
	}{
		"handler":   {arrange: job(func(context.Context, *worker.Task[msg]) error { return errBoom }), outcome: "requeue"},
		"permanent": {arrange: job(func(context.Context, *worker.Task[msg]) error { return worker.Permanent(errBoom) }), outcome: "ack"},
		"panic":     {arrange: job(func(context.Context, *worker.Task[msg]) error { panic("boom") }), outcome: "requeue"},
		"not_terminal": {
			arrange: job(func(context.Context, *worker.Task[msg]) error { return nil }), outcome: "keep",
		},
		"store": {
			arrange: func(_ *testing.T, f *fixture) {
				f.store.fail["take"] = errBoom
				_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete})
			},
			outcome: "retry",
		},
		"subscriber": {
			body: event,
			arrange: func(_ *testing.T, f *fixture) {
				_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { return 0, errBoom })
			},
			outcome: "retry",
		},
		"unreadable": {
			body:    `{"Type":"Notification","Message":"{}"}`,
			arrange: func(*testing.T, *fixture) {}, outcome: "keep",
		},
		"no_handler": {arrange: func(*testing.T, *fixture) {}, outcome: "keep"},
		"invalid":    {body: invalid, arrange: func(*testing.T, *fixture) {}, outcome: "ack"},
	} {
		t.Run(name, func(t *testing.T) {
			sr, reader := recordSpans(t), readMetrics(t)
			body := tc.body
			if body == "" {
				body = jobBody(t, message())
			}
			f := observed(t, worker.Options{}, body)
			tc.arrange(t, f)

			f.once(t.Context(), 1)
			if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.error")); !slices.Equal(got, []string{name}) {
				t.Errorf("span error = %v, want [%s]", got, name)
			}
			got := histogram(t, reader, "acme.worker.handle.duration")
			if len(got) != 1 || got[0].attrs["acme.worker.error"] != name || got[0].attrs["acme.worker.outcome"] != tc.outcome {
				t.Errorf("handle duration = %+v, want error %s and outcome %s", got, name, tc.outcome)
			}
		})
	}
}

func TestLoop_SubscriberPanics_ErrorIsPanic(t *testing.T) {
	sr := recordSpans(t)
	f := observed(t, worker.Options{}, eventBody(t, "item.created", "a"))
	_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { panic("boom") })

	f.once(t.Context(), 1)
	if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.error")); !slices.Equal(got, []string{"panic"}) {
		t.Errorf("span error = %v, want [panic]", got)
	}
}

func TestLoop_Handled_SetsNoError(t *testing.T) {
	sr, reader := recordSpans(t), readMetrics(t)
	f := observed(t, worker.Options{}, jobBody(t, message()))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete})

	f.once(t.Context(), 1)
	if got := spanAttr(sr, "worker.handle", "acme.worker.error"); len(got) != 0 {
		t.Errorf("span error = %v, want none", got)
	}
	if got := histogram(t, reader, "acme.worker.handle.duration"); len(got) != 1 || got[0].attrs["acme.worker.error"] != "" {
		t.Errorf("handle duration = %+v, want no error attribute", got)
	}
}

func TestLoop_Requeue_SetsReason(t *testing.T) {
	for name, tc := range map[string]struct {
		body    string
		arrange func(*fixture, msg)
	}{
		"later": {
			body: eventBody(t, "item.created", "a"),
			arrange: func(f *fixture, _ msg) {
				_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { return time.Second, nil })
			},
		},
		"lease_held": {arrange: func(f *fixture, m msg) {
			f.store.Put(worker.Item[msg]{Message: m, Status: worker.StatusRunning, LeaseUntil: t0.Add(time.Minute), Attempt: 1})
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete})
		}},
		"released": {arrange: func(f *fixture, _ msg) {
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error { return worker.ErrReleased }})
		}},
		"backoff": {arrange: func(f *fixture, _ msg) {
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error { return errBoom }})
		}},
		"canceling": {arrange: func(f *fixture, m msg) {
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
				f.store.edit(m, func(it *worker.Item[msg]) { it.Status = worker.StatusCanceling })
				return errBoom
			}})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			sr, reader := recordSpans(t), readMetrics(t)
			m := message()
			body := tc.body
			if body == "" {
				body = jobBody(t, m)
			}
			f := observed(t, worker.Options{}, body)
			tc.arrange(f, m)

			f.once(t.Context(), 1)
			if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.requeue_reason")); !slices.Equal(got, []string{name}) {
				t.Errorf("span requeue reason = %v, want [%s]", got, name)
			}
			got := histogram(t, reader, "acme.worker.handle.duration")
			if len(got) != 1 || got[0].attrs["acme.worker.requeue_reason"] != name || got[0].attrs["acme.worker.outcome"] != "requeue" {
				t.Errorf("handle duration = %+v, want requeue with reason %s", got, name)
			}
		})
	}
}

func failingEvent(t *testing.T, count int) *fixture {
	t.Helper()
	f := observed(t, worker.Options{}, eventBody(t, "item.created", "a"))
	f.queue.counts["m-0"] = count
	_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { return 0, errBoom })
	return f
}

func TestLoop_RetryOnTheLastReceive_MarksLastReceive(t *testing.T) {
	sr, reader := recordSpans(t), readMetrics(t)
	f := failingEvent(t, 5)

	f.once(t.Context(), 1)
	if got := spanAttr(sr, "worker.handle", "acme.worker.last_receive"); len(got) != 1 || got[0].Type() != attribute.BOOL || !got[0].AsBool() {
		t.Errorf("span last_receive = %v, want [true]", got)
	}
	if got := histogram(t, reader, "acme.worker.handle.duration"); len(got) != 1 || got[0].attrs["acme.worker.last_receive"] != "true" {
		t.Errorf("handle duration = %+v, want last_receive true", got)
	}
}

func TestLoop_RetryBeforeTheLastReceive_NoLastReceive(t *testing.T) {
	sr, reader := recordSpans(t), readMetrics(t)
	f := failingEvent(t, 4)

	f.once(t.Context(), 1)
	if got := spanAttr(sr, "worker.handle", "acme.worker.last_receive"); len(got) != 0 {
		t.Errorf("span last_receive = %v, want none", got)
	}
	if got := histogram(t, reader, "acme.worker.handle.duration"); len(got) != 1 || got[0].attrs["acme.worker.last_receive"] != "" {
		t.Errorf("handle duration = %+v, want no last_receive", got)
	}
}

func TestLoop_AckOnTheLastReceive_NoLastReceive(t *testing.T) {
	sr := recordSpans(t)
	f := observed(t, worker.Options{}, eventBody(t, "item.created", "a"))
	f.queue.counts["m-0"] = 5
	_ = f.reg.Subscribe("item.created", func(context.Context, any) (time.Duration, error) { return 0, nil })

	f.once(t.Context(), 1)
	if got := spanAttr(sr, "worker.handle", "acme.worker.last_receive"); len(got) != 0 {
		t.Errorf("span last_receive = %v, want none", got)
	}
}

func TestLoop_HandlerOfTakenOverJobReturns_NoJobStatus(t *testing.T) {
	sr, reader := recordSpans(t), readMetrics(t)
	m := message()
	f := observed(t, worker.Options{}, jobBody(t, m))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
		f.store.edit(m, func(it *worker.Item[msg]) { it.Attempt, it.Status, it.FinishedAt = 2, worker.StatusSucceeded, t0 })
		return nil
	}})

	f.once(t.Context(), 1)
	if got := spanAttr(sr, "worker.handle", "acme.job.status"); len(got) != 0 {
		t.Errorf("span job status = %v, want none", got)
	}
	if got := histogram(t, reader, "acme.job.duration"); len(got) != 0 {
		t.Errorf("job duration = %+v, want none", got)
	}
	if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.outcome")); !slices.Equal(got, []string{"ack"}) {
		t.Errorf("outcome = %v, want [ack]", got)
	}
}

func TestLoop_CancelingPastItsLease_EndsWithJobStatusAndDuration(t *testing.T) {
	sr, reader := recordSpans(t), readMetrics(t)
	m := message()
	f := observed(t, worker.Options{}, jobBody(t, m))
	f.store.Put(worker.Item[msg]{
		Message: m, Status: worker.StatusCanceling, CreatedAt: t0.Add(-10 * time.Minute), LeaseUntil: t0.Add(-time.Second), Attempt: 1,
	})
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete})

	f.once(t.Context(), 1)
	if got := asStrings(spanAttr(sr, "worker.handle", "acme.job.status")); !slices.Equal(got, []string{"canceled"}) {
		t.Errorf("span job status = %v, want [canceled]", got)
	}
	got := histogram(t, reader, "acme.job.duration")
	if len(got) != 1 || got[0].sum != 600 || got[0].attrs["acme.job.status"] != "canceled" {
		t.Errorf("job duration = %+v, want one of 600s with status canceled", got)
	}
}

func TestLoop_JobFailsForGood_RecordsJobDurationAsFailed(t *testing.T) {
	reader := readMetrics(t)
	f := observed(t, worker.Options{}, jobBody(t, message()))
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
		f.clock.set(t0.Add(30 * time.Second))
		return worker.Permanent(errBoom)
	}})

	f.once(t.Context(), 1)
	got := histogram(t, reader, "acme.job.duration")
	if len(got) != 1 || got[0].sum != 30 || got[0].attrs["acme.job.status"] != "failed" {
		t.Errorf("job duration = %+v, want one of 30s with status failed", got)
	}
}

func TestLoop_HandlerOfTakenOverJob_ErrorIsTakenOver(t *testing.T) {
	for name, tc := range map[string]struct {
		result  error
		outcome string
	}{
		"returns an error":       {result: errBoom, outcome: "retry"},
		"returns a release":      {result: worker.ErrReleased, outcome: "retry"},
		"returns nil unfinished": {outcome: "keep"},
	} {
		t.Run(name, func(t *testing.T) {
			sr := recordSpans(t)
			m := message()
			f := observed(t, worker.Options{}, jobBody(t, m))
			_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(context.Context, *worker.Task[msg]) error {
				f.store.edit(m, func(it *worker.Item[msg]) { it.Attempt = 2 })
				return tc.result
			}})

			f.once(t.Context(), 1)
			if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.error")); !slices.Equal(got, []string{"taken_over"}) {
				t.Errorf("span error = %v, want [taken_over]", got)
			}
			if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.outcome")); !slices.Equal(got, []string{tc.outcome}) {
				t.Errorf("outcome = %v, want [%s]", got, tc.outcome)
			}
		})
	}
}

func TestRun_CodecPanics_RecordsKeepWithPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := readMetrics(t)
		f := observed(t, worker.Options{}, "panic")
		f.deps.Codec = panicky{f.deps.Codec}

		runUntilIdle(t, f.loop())
		got := histogram(t, reader, "acme.worker.handle.duration")
		want := map[string]string{"acme.worker.service": "reports", "acme.worker.queue": "jobs", "acme.worker.outcome": "keep", "acme.worker.error": "panic"}
		if len(got) == 0 || !maps.Equal(got[0].attrs, want) {
			t.Errorf("handle duration = %+v, want attributes %v", got, want)
		}
	})
}

func TestLoop_HeartbeatSeesTheJobEnded_RecordsJobDurationOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := readMetrics(t)
		const hb = 10 * time.Millisecond
		f := observed(t, worker.Options{Heartbeat: hb}, jobBody(t, message()))
		_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: func(ctx context.Context, task *worker.Task[msg]) error {
			f.clock.set(t0.Add(45 * time.Second))
			err := complete(ctx, task)
			<-time.After(hb + hb/2)
			return err
		}})

		f.once(t.Context(), 1)
		got := histogram(t, reader, "acme.job.duration")
		if len(got) != 1 || got[0].count != 1 || got[0].sum != 45 || got[0].attrs["acme.job.status"] != "succeeded" {
			t.Errorf("job duration = %+v, want one record of 45s with status succeeded", got)
		}
	})
}

func TestLoop_TakeoverReachesTheLimit_RecordsJobDurationAsFailed(t *testing.T) {
	sr, reader := recordSpans(t), readMetrics(t)
	m := message()
	f := observed(t, worker.Options{}, jobBody(t, m))
	f.store.Put(worker.Item[msg]{
		Message: m, Status: worker.StatusRunning, CreatedAt: t0.Add(-20 * time.Minute), LeaseUntil: t0.Add(-time.Second),
		Attempt: 1, Failures: worker.DefaultMaxErrors - 1,
	})
	_ = f.reg.AddJob("import", worker.Spec[msg]{Handler: complete})

	f.once(t.Context(), 1)
	got := histogram(t, reader, "acme.job.duration")
	if len(got) != 1 || got[0].sum != 1200 || got[0].attrs["acme.job.status"] != "failed" {
		t.Errorf("job duration = %+v, want one record of 1200s with status failed", got)
	}
	if got := spanAttr(sr, "worker.handle", "acme.worker.error"); len(got) != 0 {
		t.Errorf("span error = %v, want none: the lease expiry is counted apart", got)
	}
}
