# Events

## Idempotent subscribers

A message can be delivered twice, and when several registries of one queue subscribe to the same key, one failure delivers the message again to all of them. A subscriber therefore has to recognize an event it has already handled. The library records nothing for it, but derives the key to record, whatever your message format is.

An event value says which event it is by implementing `gobworker.Identified`:

```go
type Identified interface {
	EventSource() string
	EventID() string
}
```

The source and the ID together must be unique per event. An event sent again, after a failed send or from an outbox, must keep both; another event from the same source needs another ID. To have subscribers handle an event once more on purpose, send it with a new ID: they skip one whose ID they have seen. Your own event type implements the two methods:

```go
type OrderCreated struct {
	MessageID string `json:"message_id"`
	Order     int    `json:"order"`
}

func (OrderCreated) EventSource() string { return "orders" }
func (e OrderCreated) EventID() string   { return e.MessageID }
```

`Codec.Decode` puts the value in `Envelope.Value`, and the subscriber passes what it gets, with its own name, to `gobworker.EventKey`:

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

- `ok` is false, without an error, when the value does not implement `Identified`. The library then has no key to offer, and the application makes its own or does without
- An empty source, ID or subscriber name is an error
- The key is 64 hexadecimal characters: the SHA-256 of the source, the ID and the name, each after its length in bytes as a 64-bit big-endian integer. Stored keys depend on it, so changing it would be a breaking change

The key is built from exactly these three parts, so what `EventID` returns decides which messages count as one event. A subscriber that wants something else to decide it, such as the order number, so that two messages about one order are handled once, passes `EventKey` a value of its own type:

```go
type byOrder struct{ OrderCreated }

func (e byOrder) EventID() string { return strconv.Itoa(e.Order) }

key, _, err := gobworker.EventKey(byOrder{created}, "billing")
```

`EventKey` has no fourth part. A subscriber that needs one, such as a tenant beside the source, joins it into the source or the ID, in a way that two different pairs can never give the same string.

The library stores no key and checks none. Write the key in the same transaction as the subscriber's own writes, on the condition that it is not there yet, and treat a key that is there as an event already handled. A key written apart from those writes leaves a duplicate or a lost event when the process dies between the two. The name tells the subscribers of one event apart, such as two registries of one queue subscribed to the same key, and must stay the same once keys are stored.

## Events as CloudEvents

The loop reads no event format; `Codec.Decode` is yours. `pkg/cloudevent` is one optional format that a publisher and its subscribers can share: the JSON event format of CloudEvents 1.0.2, with the whole event in the message body. Its `Event` implements `gobworker.Identified` with the `source` and the `id`, so a subscriber derives its key as above. A service with its own format does not need the package.

The publisher writes the body and sends it itself. The library has no function that publishes an event.

```go
body, err := cloudevent.Encode(cloudevent.Event{
	ID: "order-42-created", Source: "/orders", Type: "com.example.order.created",
	Data: json.RawMessage(`{"order":42}`),
})
```

An event sent again, after a failed send or from an outbox, must keep its `ID`; another event from the same `Source` needs another one. `Data` is a JSON value and is written as it is, not as a string. `DataContentType` is written only when set; without it the data is `application/json`.

`Codec.Decode` calls `cloudevent.Decode` on the bodies that are CloudEvents. On a loop that also takes jobs in your own format, tell the two apart first, for example by the `specversion` member:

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

The probe sends every body without `specversion` to `decodeJob`. On a queue that other senders write to as well, such as Amazon S3 event notifications or Amazon EventBridge, `decodeJob` gets their bodies too. It has to tell them from jobs, and return an envelope of kind `DropEnvelope` for a body to delete without handling it, or an error wrapping `ErrUnreadable` for one to keep.

The envelope is an event with the `id` as `ID`, the `type` as `Type` and as `Key`, and the `cloudevent.Event` as `Value`. Subscribe by type, or by a prefix of it. To route by source as well, set the envelope's `Key` yourself before returning it.

The subscriber gets the `cloudevent.Event` and derives its key from it:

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

- An error wrapping `ErrUnreadable`, for a body that is not a CloudEvent of version 1.0: one that is not a JSON object, or whose `specversion` is missing, null, not a string or not `1.0`. Binary data (`data_base64`) is unreadable too. The loop keeps the message for the dead-letter queue
- An error wrapping `ErrInvalid`, for a body with `specversion` `1.0` whose `id`, `source` or `type` is missing, null, empty or not a string, or that has both `data` and `data_base64`. The loop counts the message and deletes it

A body without `specversion` was never a CloudEvent, so it is kept and not deleted. A job body passed to `Decode` by mistake is one, and so is the notification that Amazon SNS wraps a message in when it delivers to an SQS queue without raw message delivery. Such a message is received up to the queue's receive limit and ends in the dead-letter queue. For SNS, turn raw message delivery on for the subscription, or take the `Message` member out of the notification before calling `Decode`. Raw message delivery is for subscriptions of Amazon SQS queues, Firehose streams and HTTP/S endpoints. A Lambda function subscribed to a topic gets each message as `Records[].Sns.Message` of its event, and passes that string to `HandleEvent`.

Not supported: binary data, the JSON batch format, the optional attributes `subject`, `time` and `dataschema`, and extension attributes. `Encode` writes none of them. `Decode` ignores those attributes, and a batch is unreadable, as binary data is.

## Handling events outside the loop

`Registry.HandleEvent` hands one queue body to its subscriber, for a function that receives the messages itself, such as AWS Lambda. It emits no telemetry; the caller reads the error it returns.

- nil: the event is handled, or the codec drops the body
- An error wrapping `ErrInvalid`: a body the loop would count and delete. Count it and do not ask for redelivery
- An error wrapping `ErrUnreadable`, or any other error: ask for redelivery. A missing subscriber and a subscriber that asks to be called later are among these and cannot be told apart from a failure

`Registry.Subscribed(key)` reports whether an event key has a subscriber, as `Registry.Spec` does for a job kind. Call it at start, or in a test, for every event type the queue delivers; a missing subscriber otherwise shows only when a message arrives.
