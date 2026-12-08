package worker_test

import (
	"testing"

	"github.com/sasaron/gobworker/internal/worker"
)

// orderEvent is an application's own event value.
type orderEvent struct{ source, id string }

func (e orderEvent) EventSource() string { return e.source }

func (e orderEvent) EventID() string { return e.id }

func TestEventKey_SourceIDAndSubscriber_SHA256OfLengthPrefixedParts(t *testing.T) {
	got, ok, err := worker.EventKey(orderEvent{"/orders", "order-42-created"}, "billing")

	if want := "b83485e4efc924495af1e2d973438aae6dce0303553d26a9714fc6184e2dc376"; err != nil || !ok || got != want {
		t.Errorf("EventKey() = %s, %v, %v, want %s", got, ok, err, want)
	}
}

func TestEventKey_PointerToIdentifiedValue_SameKey(t *testing.T) {
	got, ok, err := worker.EventKey(&orderEvent{"/orders", "order-42-created"}, "billing")

	if want := "b83485e4efc924495af1e2d973438aae6dce0303553d26a9714fc6184e2dc376"; err != nil || !ok || got != want {
		t.Errorf("EventKey() = %s, %v, %v, want %s", got, ok, err, want)
	}
}

func TestEventKey_OtherSource_OtherKey(t *testing.T) {
	got, ok, err := worker.EventKey(orderEvent{"/invoices", "order-42-created"}, "billing")

	if want := "1c16012e204397f527d8beed51adceeb391b34203a701a119e07ac0ae50b7664"; err != nil || !ok || got != want {
		t.Errorf("EventKey() = %s, %v, %v, want %s", got, ok, err, want)
	}
}

func TestEventKey_OtherID_OtherKey(t *testing.T) {
	got, ok, err := worker.EventKey(orderEvent{"/orders", "order-43-created"}, "billing")

	if want := "4d43425f32ead8f3b7e68f578f3f88e29ed918e371b7e1e8b9052c77946e671e"; err != nil || !ok || got != want {
		t.Errorf("EventKey() = %s, %v, %v, want %s", got, ok, err, want)
	}
}

func TestEventKey_OtherSubscriber_OtherKey(t *testing.T) {
	got, ok, err := worker.EventKey(orderEvent{"/orders", "order-42-created"}, "shipping")

	if want := "95718414e430d4f055be2aa7c7a319492e3cd15f7b34b1aebe2745c06c61bcb6"; err != nil || !ok || got != want {
		t.Errorf("EventKey() = %s, %v, %v, want %s", got, ok, err, want)
	}
}

// The same bytes split at another place must not give the same key.
func TestEventKey_BoundaryBetweenSourceAndIDMoved_OtherKey(t *testing.T) {
	first, _, err1 := worker.EventKey(orderEvent{"ab", "c"}, "billing")
	second, _, err2 := worker.EventKey(orderEvent{"a", "bc"}, "billing")

	want1, want2 := "f9490ef25a7d2f5ae780fccf9e2a2719ad764a814be8765407b367c601905786", "33d04412c88495ef15107730a229910a00fef1f6b75e7d725a8bcecd5f913f3f"
	if err1 != nil || err2 != nil || first != want1 || second != want2 {
		t.Errorf("EventKey() = %s, %v and %s, %v, want %s and %s", first, err1, second, err2, want1, want2)
	}
}

func TestEventKey_BoundaryBetweenIDAndSubscriberMoved_OtherKey(t *testing.T) {
	first, _, err1 := worker.EventKey(orderEvent{"/orders", "a"}, "bc")
	second, _, err2 := worker.EventKey(orderEvent{"/orders", "ab"}, "c")

	want1, want2 := "c924311ff8dccf87028dad27783ccb127279b222fd986937380d88196e4e35bd", "37b1ac8e591c7571cade61e1a03d859c4fc61fb7d9ebd6f4cf1d9251d49a46f7"
	if err1 != nil || err2 != nil || first != want1 || second != want2 {
		t.Errorf("EventKey() = %s, %v and %s, %v, want %s and %s", first, err1, second, err2, want1, want2)
	}
}

func TestEventKey_SeparatorMovedBetweenSourceAndID_OtherKey(t *testing.T) {
	first, _, err1 := worker.EventKey(orderEvent{"a#b", "c"}, "billing")
	second, _, err2 := worker.EventKey(orderEvent{"a", "b#c"}, "billing")

	want1, want2 := "b12dbb4e1c6e09e1a68438e8e70e21a6de385828f4fce9e3832c627ab3273e54", "50c55514a0bb0de76d27f3c35c2f3fdd8045ab99efdc72ea6b49e454adbb0a04"
	if err1 != nil || err2 != nil || first != want1 || second != want2 {
		t.Errorf("EventKey() = %s, %v and %s, %v, want %s and %s", first, err1, second, err2, want1, want2)
	}
}

func TestEventKey_EmptyPart_Rejected(t *testing.T) {
	cases := map[string]struct {
		event      orderEvent
		subscriber string
	}{
		"gobworker: event key without source":     {orderEvent{"", "order-42-created"}, "billing"},
		"gobworker: event key without ID":         {orderEvent{"/orders", ""}, "billing"},
		"gobworker: event key without subscriber": {orderEvent{"/orders", "order-42-created"}, ""},
	}
	for want, c := range cases {
		t.Run(want, func(t *testing.T) {
			got, ok, err := worker.EventKey(c.event, c.subscriber)

			if got != "" || !ok || err == nil || err.Error() != want {
				t.Errorf("EventKey() = %q, %v, %v, want %s", got, ok, err, want)
			}
		})
	}
}

func TestEventKey_ValueNotIdentified_NotOKWithoutError(t *testing.T) {
	for name, value := range map[string]any{"string": "order 42 created", "struct": struct{ ID string }{"order-42"}, "nil": nil} {
		t.Run(name, func(t *testing.T) {
			got, ok, err := worker.EventKey(value, "billing")

			if got != "" || ok || err != nil {
				t.Errorf("EventKey() = %q, %v, %v, want no key, false and no error", got, ok, err)
			}
		})
	}
}

// An empty subscriber is not reported for a value the application keys itself.
func TestEventKey_ValueNotIdentifiedAndNoSubscriber_NotOKWithoutError(t *testing.T) {
	got, ok, err := worker.EventKey("order 42 created", "")

	if got != "" || ok || err != nil {
		t.Errorf("EventKey() = %q, %v, %v, want no key, false and no error", got, ok, err)
	}
}
