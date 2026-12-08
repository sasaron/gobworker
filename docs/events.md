# Events

## Idempotent subscribers

A queue can deliver a message more than once. When several registries on one queue subscribe to the same event key, a failure of one subscriber means that the message is delivered again to all of them. A subscriber therefore has to recognize an event that it has already handled.

The library does not record which events a subscriber has handled. It derives the key that the subscriber records, and it does so for any message format.

An event value tells the library which event it is by implementing `gobworker.Identified`:

```go
type Identified interface {
	EventSource() string
	EventID() string
}
```

The source and the ID together must be unique for each event:

- When you send the same event again, after a failed send or from an outbox, keep the same source and the same ID
- Give a different event from the same source a different ID
- When you want subscribers to handle an event again on purpose, send it with a new ID. Subscribers skip an event whose ID they have already seen

Your own event type implements the two methods:

```go
type OrderCreated struct {
	MessageID string `json:"message_id"`
	Order     int    `json:"order"`
}

func (OrderCreated) EventSource() string { return "orders" }
func (e OrderCreated) EventID() string   { return e.MessageID }
```

`Codec.Decode` puts the event value in `Envelope.Value`. The subscriber receives that value and passes it to `gobworker.EventKey`, together with the subscriber's own name:

```go
_ = reg.Subscribe("order.created", func(ctx context.Context, value any) (time.Duration, error) {
	key, ok, err := gobworker.EventKey(value, "billing")
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, errors.New("event without a source and an ID")
	}
	return 0, chargeOnce(ctx, key, value)
})
```

`EventKey` returns a key, a flag `ok` and an error:

- `ok` is false, and the error is nil, when the value does not implement `Identified`. The library then has no key to offer. The application derives its own key or runs without one
- The error is not nil when the source, the ID or the subscriber name is empty
- The key is 64 hexadecimal characters. It is the SHA-256 of the source, the ID and the name, each preceded by its length in bytes as a 64-bit big-endian integer. Stored keys depend on this format, so changing it would be a breaking change

The key is built from exactly these three parts. What `EventID` returns therefore decides which messages count as the same event. A subscriber may want something else to decide this. For example, it may want the order number to decide, so that it handles two messages about one order only once. That subscriber passes `EventKey` a value of its own type:

```go
type byOrder struct{ OrderCreated }

func (e byOrder) EventID() string { return strconv.Itoa(e.Order) }

key, _, err := gobworker.EventKey(byOrder{created}, "billing")
```

`EventKey` has no fourth part. A subscriber that needs one, such as a tenant in addition to the source, joins it into the source or the ID. The join must be unambiguous: two different pairs must never give the same string.

The library does not store keys and does not check them. The subscriber does both:

- Write the key in the same transaction as the subscriber's own writes, on the condition that the key is not stored yet
- Treat a key that is already stored as an event that was already handled

If the key is written outside that transaction and the process dies between the two writes, the event is handled twice or lost.

The name tells the subscribers of one event apart, such as two registries on one queue that subscribe to the same key. The name must stay the same once keys are stored.

## Events as CloudEvents

The loop does not read any event format. You write `Codec.Decode` yourself. `pkg/cloudevent` is an optional package with one format that a publisher and its subscribers can share. The format is the JSON event format of CloudEvents 1.0.2, with the whole event in the message body. The package's `Event` implements `gobworker.Identified` with its `source` and `id`, so a subscriber derives its key as described above. A service that has its own format does not need the package.

The publisher writes the body and sends it. The library has no function that publishes an event.

```go
body, err := cloudevent.Encode(cloudevent.Event{
	ID: "order-42-created", Source: "/orders", Type: "com.example.order.created",
	Data: json.RawMessage(`{"order":42}`),
})
```

When you send an event again, after a failed send or from an outbox, keep its `ID`. Give a different event from the same `Source` a different `ID`. `Data` is a JSON value, and `Encode` writes it as it is, not as a string. `Encode` writes `DataContentType` only when it is set. Without it, the data is `application/json`.

`Codec.Decode` calls `cloudevent.Decode` for the bodies that are CloudEvents. If the loop also takes jobs in your own format, `Codec.Decode` first has to tell the two kinds of body apart, for example by the `specversion` member:

```go
func (codec) Decode(body []byte) (gobworker.Envelope[Job], error) {
	var probe struct {
		SpecVersion string `json:"specversion"`
	}
	if json.Unmarshal(body, &probe) == nil && probe.SpecVersion != "" {
		return cloudevent.Decode[Job](body)
	}
	return decodeJob(body)
}
```

This probe sends every body without `specversion` to `decodeJob`. Other senders may write to the same queue, such as Amazon S3 event notifications or Amazon EventBridge. `decodeJob` then receives their bodies too, and has to tell them apart from jobs:

- For a body that the loop should delete without handling it, `decodeJob` returns an envelope of kind `DropEnvelope`
- For a body that the loop should keep, `decodeJob` returns an error that wraps `ErrUnreadable`

`cloudevent.Decode` returns an event envelope. Its `ID` is the event's `id`. Its `Type` and its `Key` are both the event's `type`. Its `Value` is the `cloudevent.Event`. Subscribe by the type, or by a prefix of the type. To route by the source as well, set the envelope's `Key` yourself before `Codec.Decode` returns the envelope.

The subscriber receives the `cloudevent.Event` and derives its key from it:

```go
_ = reg.Subscribe("com.example.order.created", func(ctx context.Context, value any) (time.Duration, error) {
	e, ok := value.(cloudevent.Event)
	if !ok {
		return 0, errors.New("not a CloudEvent")
	}
	key, _, err := gobworker.EventKey(e, "billing")
	if err != nil {
		return 0, err
	}
	return 0, chargeOnce(ctx, key, e.Data)
})
```

`Decode` returns these errors:

- An error that wraps `ErrUnreadable`, for a body that is not a CloudEvent of version 1.0. That is a body that is not a JSON object, or a body whose `specversion` is missing, null, not a string or not `1.0`. A body with binary data (`data_base64`) is unreadable too. The loop keeps the message until the dead-letter queue takes it
- An error that wraps `ErrInvalid`, for a body with `specversion` `1.0` that has one of two faults: its `id`, `source` or `type` is missing, null, empty or not a string, or it has both `data` and `data_base64`. The loop counts the message and deletes it

A body without `specversion` was never a CloudEvent, so the loop keeps it and does not delete it. Two examples are a job body that was passed to `Decode` by mistake, and the notification that Amazon SNS wraps a message in when it delivers to an SQS queue without raw message delivery. The queue delivers such a message until the queue's receive limit is reached, and the message then goes to the dead-letter queue.

For Amazon SNS, turn on raw message delivery for the subscription, or take the `Message` member out of the notification before you call `Decode`. Raw message delivery is available for subscriptions of Amazon SQS queues, Firehose streams and HTTP/S endpoints. A Lambda function that is subscribed to a topic receives each message as `Records[].Sns.Message` in its event, and passes that string to `HandleEvent`.

The package does not support binary data, the JSON batch format, the optional attributes `subject`, `time` and `dataschema`, or extension attributes. `Encode` writes none of them. `Decode` ignores those attributes. `Decode` reports a batch as unreadable, as it does binary data.

## Handling events outside the loop

`Registry.HandleEvent` passes one queue body to its subscriber. It is for a function that receives the messages itself, such as an AWS Lambda function. `HandleEvent` emits no telemetry. The caller acts on the error that `HandleEvent` returns:

- nil: the event was handled, or the codec dropped the body
- An error that wraps `ErrInvalid`: the loop would count this body and delete it. Count it and do not ask for redelivery
- An error that wraps `ErrUnreadable`, or any other error: ask for redelivery. A missing subscriber and a subscriber that asks to be called again later are returned as errors of this kind, and the caller cannot tell them apart from a failure

`Registry.Subscribed(key)` reports whether an event key has a subscriber, as `Registry.Spec` does for a job kind. Call `Subscribed` at start, or in a test, for every event type that the queue delivers. Otherwise a missing subscriber shows only when a message arrives.
