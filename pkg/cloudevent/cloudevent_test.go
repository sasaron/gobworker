package cloudevent_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/sasaron/gobworker/pkg/cloudevent"
	"github.com/sasaron/gobworker/pkg/gobworker"
)

type msg struct{}

func (msg) JobRef() gobworker.Ref { return gobworker.Ref{} }

// codec reads every body as a CloudEvent.
type codec struct{}

func (codec) Decode(body []byte) (gobworker.Envelope[msg], error) {
	return cloudevent.Decode[msg](body)
}

func (codec) Encode(string, msg) ([]byte, error) { return nil, errors.New("no jobs") }

func (codec) Context(ctx context.Context, _ msg) context.Context { return ctx }

func (codec) Attributes(msg) []attribute.KeyValue { return nil }

// A subscriber derives its key from the event a publisher encoded, through the public packages.
func TestHandleEvent_EncodedEvent_SubscriberDerivesItsKey(t *testing.T) {
	body, err := cloudevent.Encode(cloudevent.Event{
		ID: "order-42-created", Source: "/orders", Type: "com.example.order.created", Data: json.RawMessage(`{"order":42}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	var key, data string
	reg := gobworker.NewRegistry[msg]()
	err = reg.Subscribe("com.example.order.created", func(_ context.Context, value any) (time.Duration, error) {
		e, ok := value.(cloudevent.Event)
		if !ok {
			return 0, errors.New("not a CloudEvent")
		}
		data = string(e.Data)
		key, err = cloudevent.Key(e.Source, e.ID, "billing")
		return 0, err
	})
	if err != nil {
		t.Fatal(err)
	}

	err = reg.HandleEvent(t.Context(), codec{}, body)

	wantKey := "b83485e4efc924495af1e2d973438aae6dce0303553d26a9714fc6184e2dc376"
	if err != nil || key != wantKey || data != `{"order":42}` {
		t.Errorf("HandleEvent() = %v, key %s, data %s, want key %s and data {\"order\":42}", err, key, data, wantKey)
	}
}

// A body without a required attribute is one the loop would count and delete.
func TestHandleEvent_EventWithoutSource_Invalid(t *testing.T) {
	reg := gobworker.NewRegistry[msg]()

	err := reg.HandleEvent(t.Context(), codec{}, []byte(`{"specversion":"1.0","id":"e-1","type":"t"}`))

	want := "gobworker: invalid event: gobworker: invalid message: CloudEvent has no source"
	if !errors.Is(err, gobworker.ErrInvalid) || err.Error() != want {
		t.Errorf("HandleEvent() error = %v, want %s", err, want)
	}
}
