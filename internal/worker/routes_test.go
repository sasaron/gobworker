package worker_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/sasaron/gobworker/internal/job"
	"github.com/sasaron/gobworker/internal/registry"
)

func subscribeByName(t *testing.T, reg *registry.Registry[msg]) {
	t.Helper()
	if err := reg.Subscribe("item.created", func(_ context.Context, v any) (time.Duration, error) {
		switch _, name, _ := itemName(v); name {
		case "fail":
			return 0, errBoom
		case "later":
			return time.Minute, nil
		}
		return 0, nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestHandleEvent_SameBodyAsTheLoop_SameClass(t *testing.T) {
	for name, tc := range map[string]struct {
		body    string
		outcome string
		failure []string
		// is is the sentinel HandleEvent's error wraps; failed says it returns an error at all.
		is     error
		failed bool
	}{
		"handled":       {body: eventBody(t, "item.created", "ok"), outcome: "ack"},
		"invalid":       {body: mismatched(t), outcome: "ack", failure: []string{"invalid"}, is: job.ErrInvalid, failed: true},
		"unreadable":    {body: "{", outcome: "keep", failure: []string{"unreadable"}, is: job.ErrUnreadable, failed: true},
		"no subscriber": {body: eventBody(t, "item.deleted", "ok"), outcome: "keep", failure: []string{"no_handler"}, failed: true},
		"failure":       {body: eventBody(t, "item.created", "fail"), outcome: "retry", failure: []string{"subscriber"}, is: errBoom, failed: true},
		"later":         {body: eventBody(t, "item.created", "later"), outcome: "requeue", failed: true},
	} {
		t.Run(name, func(t *testing.T) {
			sr := recordSpans(t)
			f := observed(t, job.Options{}, tc.body)
			subscribeByName(t, f.reg)
			f.once(t.Context(), 1)
			if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.outcome")); !slices.Equal(got, []string{tc.outcome}) {
				t.Errorf("loop outcome = %v, want [%s]", got, tc.outcome)
			}
			if got := asStrings(spanAttr(sr, "worker.handle", "acme.worker.error")); !slices.Equal(got, tc.failure) {
				t.Errorf("loop error = %v, want %v", got, tc.failure)
			}

			reg := registry.New[msg]()
			subscribeByName(t, reg)
			err := reg.HandleEvent(t.Context(), codec{service: service}, []byte(tc.body))
			if (err != nil) != tc.failed || tc.is != nil && !errors.Is(err, tc.is) {
				t.Errorf("HandleEvent() error = %v, want failed %v wrapping %v", err, tc.failed, tc.is)
			}
			if errors.Is(err, job.ErrInvalid) != (name == "invalid") || errors.Is(err, job.ErrUnreadable) != (name == "unreadable") {
				t.Errorf("HandleEvent() error = %v, want ErrInvalid only for invalid and ErrUnreadable only for unreadable", err)
			}
		})
	}
}
