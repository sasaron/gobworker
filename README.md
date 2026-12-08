# gobworker

[![release](https://img.shields.io/github/v/release/sasaron/gobworker)](https://github.com/sasaron/gobworker/releases)
[![go.dev docs](https://img.shields.io/badge/go.dev-docs-007d9c?logo=go&logoColor=white)](https://pkg.go.dev/github.com/sasaron/gobworker)
[![ci](https://img.shields.io/github/actions/workflow/status/sasaron/gobworker/ci.yml?branch=main&label=ci&logo=github)](https://github.com/sasaron/gobworker/actions/workflows/ci.yml)
[![openssf scorecard](https://api.scorecard.dev/projects/github.com/sasaron/gobworker/badge)](https://scorecard.dev/viewer/?uri=github.com/sasaron/gobworker)

Run long jobs, event handlers and scheduled tasks from one message queue, with each job's state kept in a key-value store.

A job message creates a job item, which the worker holds with a lease while the handler runs and renews from the handler's checkpoints. A crashed worker's lease runs out and another worker takes the job over; a failed job is retried with backoff up to a limit. Event messages go to subscribers, and scheduled tasks run once per period under a job ID derived from the period, so a second trigger for the same period is dropped. Drivers are provided for Amazon SQS, Amazon DynamoDB, Amazon ECS task scale-in protection, and in-memory ones for tests.

## Requirements

- Go 1.26 or later
- For the AWS drivers: an SQS standard queue, a DynamoDB table with the keys below, and for `ecsprotect`, an ECS task with the agent endpoint (`ECS_AGENT_URI`)

## Install

```sh
go get github.com/sasaron/gobworker
```

The packages to import are under `pkg/`:

- `github.com/sasaron/gobworker/pkg/gobworker`: the loop, the registry and the interfaces
- `github.com/sasaron/gobworker/pkg/dynamostore`: job items in Amazon DynamoDB
- `github.com/sasaron/gobworker/pkg/sqsqueue`: Amazon SQS queues
- `github.com/sasaron/gobworker/pkg/ecsprotect`: Amazon ECS task scale-in protection
- `github.com/sasaron/gobworker/pkg/memstore` and `github.com/sasaron/gobworker/pkg/memqueue`: in-memory drivers for tests
- `github.com/sasaron/gobworker/pkg/cloudevent`: optional, events in the JSON format of CloudEvents

Their types are aliases of the implementation under `internal/`, whose doc comments describe the fields and methods.

## Usage

The library is generic over your job message type. The type tells the library its partition (for example a tenant), job ID and kind; a `Codec` turns queue bodies into messages and back, and an `ItemCodec` turns messages into stored fields. A service with scheduled tasks or reruns also gives a `RunCodec`, which builds the jobs the library starts itself, triggers, units of long scheduled tasks and reruns, and derives their job IDs.

```go
type Job struct {
	Tenant, ID, Kind string
	Payload          []byte
}

func (j Job) JobRef() gobworker.Ref {
	return gobworker.Ref{Partition: j.Tenant, ID: j.ID, Kind: j.Kind}
}
```

Register job kinds, event subscriptions and scheduled tasks, then run the loop:

```go
opts := gobworker.Options{Prefix: "myapp"}
periods := []gobworker.Period{
	{Name: "cleanup", Every: 24 * time.Hour},
	{Name: "nightly-import", Every: 24 * time.Hour},
}
reg := gobworker.NewRegistry[Job](periods...)

_ = reg.AddJob("import", gobworker.Spec[Job]{
	Handler: func(ctx context.Context, t *gobworker.Task[Job]) error {
		for i := range batches {
			canceled, err := t.Step(ctx, func(ctx context.Context) (gobworker.Progress, error) {
				return importBatch(ctx, t.Message, i)
			})
			if err != nil || canceled {
				return err
			}
		}
		if err := t.Finalize(ctx); err != nil {
			return err
		}
		return t.Finish(ctx, "")
	},
	Protect: time.Hour,
	Timeout: time.Hour,
})
_ = reg.Subscribe("item.changed", onItemChanged)
// A short task runs inside its trigger job; a long one sends one job per unit, here one per tenant.
_ = reg.AddScheduledFunc("cleanup", 0, cleanup)
_ = reg.AddScheduledJobs("nightly-import", "import", importUnits)

store, err := dynamostore.New[Job](dynamodb.NewFromConfig(cfg), "jobs", itemCodec{}, opts)
if err != nil {
	return err
}
sqsClient := sqs.NewFromConfig(cfg)
d := gobworker.Deps[Job]{
	Service: "reports", Options: opts, Store: store,
	Queues: []gobworker.QueueConfig[Job]{
		{Name: "jobs", Registries: []*gobworker.Registry[Job]{reg}},
	},
	OpenQueue: func(ctx context.Context, name string) (gobworker.Queue, error) {
		return sqsqueue.Resolve(ctx, sqsClient, name)
	},
	Codec: codec{}, RunCodec: runCodec{},
}
if p, ok := ecsprotect.FromEnv(); ok {
	d.Protector = p
}
loop, err := gobworker.New(d)
if err != nil {
	return err
}
if len(os.Args) > 1 && os.Args[1] == "schedule" {
	return loop.Trigger(ctx, os.Args[1:])
}
return loop.Run(ctx)
```

A scheduler (for example a cron task) starts the same binary with `schedule <name> [<scheduled time> [--attempt <n>]]`, and `Loop.Trigger` sends the job that runs the task once. `Loop.Rerun(ctx, partition, jobID)` sends a failed job of a kind marked `Rerunnable` again under a new job ID. `New` opens nothing: `Run` and `Once` open the queues, and `Trigger` and `Rerun` open a queue only for the job they send, after every check has passed, so a command refused by its checks touches no queue. A scheduler process may build its registries with the periods alone, without handlers, so that it opens nothing the handlers need. Its `Parts` may then name schedules only: a part that names a job kind is rejected unless that process registers the kind too.

By default `Trigger`, `Rerun` and the units of long scheduled tasks go to the queue that takes the job's kind, through a whole registry or a part. Set `Deps.Dispatch` to route them yourself, for example through your own outbox.

### Sending jobs

Write the body with `Codec.Encode` and send it on the queue that handles the kind, or through your own outbox:

```go
body, err := codec{}.Encode("reports", Job{Tenant: "t-1", ID: "import-42", Kind: "import", Payload: p})
if err != nil {
	return err
}
return queue.Send(ctx, body, 0)
```

The job ID is the unit of deduplication: a second request with the same ID finds the item and is dropped. This holds while the item exists, until the job ends and for `Retention` after.

### Idempotent subscribers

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

### Events as CloudEvents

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

### Canceling jobs

`dynamostore.Table.Cancel` cancels by key. A job not taken yet gets a `canceled` item, so its message is dropped when it arrives. A running job becomes `canceling`: `Task.Step` then ends it as `canceled` and reports it to the handler, which returns; a handler that uses `Task.Checkpoint` sees `canceling` and calls `Task.MarkCanceled`. A canceling job whose lease runs out ends as `canceled` on the next receive. Other statuses are returned unchanged.

```go
status, err := store.Cancel(ctx, "t-1", "import-42", time.Now())
```

### Listing failed jobs

`dynamostore.Table.Failed` yields the jobs a service took that failed at or after a time, newest first. It needs the index described under [dynamostore](#dynamostore).

```go
for it, err := range store.Failed(ctx, "reports", time.Now().Add(-24*time.Hour)) {
	if err != nil {
		return err
	}
	fmt.Println(it.Message.ID, it.FinishedAt, it.FailureReason)
}
```

- A job that failed before the driver wrote `failed_in` is not listed
- A job that was rerun stays listed, under its own ID
- An item past `expires_at` can still appear until DynamoDB deletes it

### Handling events outside the loop

`Registry.HandleEvent` hands one queue body to its subscriber, for a function that receives the messages itself, such as AWS Lambda. It emits no telemetry; the caller reads the error it returns.

- nil: the event is handled, or the codec drops the body
- An error wrapping `ErrInvalid`: a body the loop would count and delete. Count it and do not ask for redelivery
- An error wrapping `ErrUnreadable`, or any other error: ask for redelivery. A missing subscriber and a subscriber that asks to be called later are among these and cannot be told apart from a failure

`Registry.Subscribed(key)` reports whether an event key has a subscriber, as `Registry.Spec` does for a job kind. Call it at start, or in a test, for every event type the queue delivers; a missing subscriber otherwise shows only when a message arrives.

`Loop.Once` handles one message, as one turn of a `Run` worker does, on a loop of one queue; tests step a loop with it. `Registry.Spec` returns a kind as registered, for example to read `Rerunnable`.

`Deps.Now` and `Deps.Logger` default to `time.Now` and `slog.Default()`, and `TracerProvider` and `MeterProvider` to the global ones. Tests can run the loop on `memqueue` and `memstore` with a fake clock.

### Configuration

`Deps.Queues` says which queues a loop reads. Each `QueueConfig` has a name, a concurrency (zero means 1) and the registries, or parts of registries, that handle the queue's messages. `Run` and `Once` open every queue through `Deps.OpenQueue`, refuse to start if any can't be opened, and check each queue's job kinds against that queue's limits. A missing queue is found only when the opener checks that it exists: `sqsqueue.Resolve` does, `sqsqueue.New` with a URL does not. A job kind or a schedule is on one queue only, so the jobs the library sends have one destination; a registry with only event subscriptions may serve several queues. A job sent to a queue that does not take its kind is kept until the dead-letter queue takes it. Units of a long scheduled task go to the queue that handles their kind. Spans and metrics keep the one `Options.Prefix`.

```go
queues := []gobworker.QueueConfig[Job]{
	{Name: "imports", Concurrency: 4, Registries: []*gobworker.Registry[Job]{imports}},
	{Name: "reports", Concurrency: 1, Registries: []*gobworker.Registry[Job]{reports}},
	{Name: "events", Concurrency: 8, Registries: []*gobworker.Registry[Job]{events}},
}
```

Here `events` holds only event subscriptions; `imports` and `reports` hold the job kinds and schedules of their queue.

A queue may take part of a registry through `Parts`, so one registry can be split over several queues:

```go
queues := []gobworker.QueueConfig[Job]{
	{Name: "job-long", Concurrency: 4, Parts: []gobworker.Part[Job]{{Registry: reg, Jobs: []string{"import"}}}},
	{Name: "event", Concurrency: 16, Parts: []gobworker.Part[Job]{{Registry: reg, Jobs: []string{"plan"}, Schedules: []string{"daily"}, Events: true}}},
}
```

Every job kind and schedule of a registry listed in `Parts` must be on some queue. Its event subscriptions may be on several queues or on none.

Several registries of one queue may subscribe to the same event key, or to prefixes that overlap. Each registry looks the key up on its own, an exact subscription before a prefix, and the loop calls every subscriber found, one after another, in the order of the queue's `Registries` and then its `Parts`. A subscriber that fails does not keep the later ones from being called. The message is deleted only when all of them return nil; otherwise it is delivered again to all of them, including those that had returned nil, so every subscriber must be idempotent. The first failure in that order decides whether the visibility is extended or left as is. With no failure, the longest `requeueAfter` sends the message again once. The queue's visibility timeout and the stop timeout then have to cover the subscribers of one key together, not the longest one alone.

`Run` starts as many workers on a queue as its concurrency. Each worker receives one message and handles it to the end, so a queue never handles more than its concurrency, and a queue whose workers are busy with long jobs does not hold up the others. Handlers, subscribers, the codecs, `Now` and `Rand` are then called from several goroutines at once. `Once` handles one message and refuses a loop of several queues.

### Options

Build one `Options` value and pass the same one to the loop (`Deps.Options`) and the store driver (`dynamostore.New`). Zero fields take these defaults, and negative durations and counts are rejected. `Run` and `Once` fill the `Spec` fields left zero from `Deps.Options`; `Registry.Spec` still returns them as registered.

| Field | Default |
| --- | --- |
| `Lease` | 5m |
| `Timeout` | 6h |
| `MaxErrors` | 5 |
| `Backoff` | 1m, 2m, 4m, 8m |
| `Retention` | 90 days |
| `RetryWindow` | 24h |
| `Heartbeat` | 1m |
| `RedeliveryBase` | 30s |
| `RedeliveryMax` | 15m |
| `ReceiveWait` | 20s |
| `ReceiveRetry` | 5s |
| `CallTimeout` | 10s |
| `Location` | UTC |
| `TimeLayout` | RFC 3339 |
| `Prefix` | `gobworker` |
| `TriggerPrefix` | `schedule:` |
| `Semconv` | off |

- `ReceiveWait` is the long-polling wait of one receive. Zero takes the default, so short polling cannot be chosen. `sqsqueue` rounds a wait up to whole seconds
- `ReceiveRetry` is the wait after a failed receive
- `Heartbeat` must be shorter than `Lease`: a message's visibility is set from the lease and extended only on a heartbeat. A `Spec.Lease` and the lease of a short scheduled task are not compared with it
- `RedeliveryBase` is the visibility of a message kept after a transient failure. It doubles per receive up to `RedeliveryMax` and is jittered by 10% below that cap
- `CallTimeout` bounds each call the loop makes itself: store, queue and protector calls, the `Finalize` and `Finish` of the scheduled-task handlers, each `Dispatch` of a unit, each `OpenQueue` call, and the calls of `Trigger` and `Rerun`. Calls a handler makes through `Task` use the handler's context

### Telemetry

Metric names and span attributes start with `Options.Prefix`:

- Counters `<prefix>.worker.discarded`, `<prefix>.worker.redelivered`, `<prefix>.worker.lease_expired` (a takeover that counts a failure) and `<prefix>.worker.overdue` (once per take of a job past its timeout)
- Histograms in seconds: `<prefix>.worker.handle.duration`, one record per received message, and `<prefix>.job.duration`, from a job's first take to its end
- Attributes `<prefix>.worker.service`, `.worker.queue` (the configured queue name), `.worker.event_type`, `.worker.receive_count` (an integer) and `.worker.outcome` (`ack`, `requeue`, `keep` or `retry`)
- Attributes `<prefix>.worker.error` (`handler`, `permanent`, `panic`, `not_terminal`, `store`, `subscriber`, `unreadable`, `no_handler`, `invalid` or `taken_over`), `.worker.requeue_reason` (`later`, `lease_held`, `released`, `backoff` or `canceling`) and the flag `.worker.last_receive`, set on a `retry` or `keep` at the last receive the queue allows
- Attributes `<prefix>.job.kind`, `.job.id` and `.job.status`, and the flags `.job.lease_expired` and `.job.overdue` (always `true` when present)
- `.worker.handle.duration` carries the service, queue, event type, job kind, outcome, error, requeue reason, last-receive flag and job status; `.job.duration` the service, job kind and job status. Neither carries the job ID

`Options.Semconv` adds the OpenTelemetry messaging conventions of v1.45.0, which are in development and may be renamed by a later release:

- The handle span is named `process <queue name>` instead of `worker.handle`, and gains `messaging.system.name` (from the queue driver, `aws.sqs` for `sqsqueue`), `messaging.operation.name` and `messaging.operation.type` (both `process`), `messaging.destination.name` (the configured queue name) and `messaging.message.id`
- A receive with `.worker.error` also gets `error.type` with the same value, and the span an error status
- The metrics `messaging.process.duration` and `messaging.client.consumed.messages` are added
- `Run` rejects `Semconv` on a queue that reports no messaging system

Spans are named `worker.handle`, `worker.job.lease_expired` and `worker.job.overdue`. Logs use `log/slog` with snake_case keys. What each signal means for an operator, and what to alarm on, is in [docs/operability.md](docs/operability.md).

## Drivers

### dynamostore

The table needs these keys. The item key is `pk = <partition>#JOB#<job ID>` and `sk = JOB`.

| Attribute | Type | Role |
| --- | --- | --- |
| `pk` | S | partition key |
| `sk` | S | sort key |
| `expires_at` | N | TTL attribute, set on terminal items to the end time plus `Retention` |
| `failed_in` | S | partition key of the index `failed`: the service, set on failed items only |
| `finished_at` | S | sort key of the index `failed` |

`Failed` needs a global secondary index named `failed` on `failed_in` and `finished_at` that projects keys only. Only failed items have `failed_in`, so the index holds nothing else and costs one index write per failed job. Without `Failed`, the index is not needed.

Other attributes are written by the driver: `service`, `kind`, `status`, `payload`, `created_at`, `finished_at`, `lease_until`, `attempt`, `failures`, `released_attempt`, `failure_attempt`, `failure_reason`, `result`, `total`, `succeeded`, `failed` and `failed_in`. `ItemCodec` may add string attributes through the meta that `Fields` returns; a key that collides with these is rejected. Times are written as `2006-01-02T15:04:05.000000Z07:00` in `Options.Location`.

Enable TTL on `expires_at` to delete finished items. IAM actions on the table: `dynamodb:PutItem`, `dynamodb:GetItem` and `dynamodb:UpdateItem`, and `dynamodb:Query` on the index for `Failed`.

### sqsqueue

IAM actions on the queue: `sqs:SendMessage`, `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:ChangeMessageVisibility`, plus `sqs:GetQueueUrl` and `sqs:GetQueueAttributes` for `Resolve`. A process that only sends, such as a scheduler, needs `sqs:SendMessage` and the two actions of `Resolve`. On a queue encrypted with a customer managed KMS key, a process that sends also needs `kms:GenerateDataKey` and `kms:Decrypt` on the key, and one that receives needs `kms:Decrypt`. The loop does both: it sends a message again after a `requeueAfter`.

The queue needs:

- A redrive policy to a dead-letter queue. Messages the loop keeps, such as an unreadable body or a kind without a handler, leave the queue only through it, or when the queue's retention period ends and the message is deleted. A job that fails is not one of them: it ends as a `failed` item and its message is deleted. `Resolve` reads the policy's `maxReceiveCount`, and `Run` logs a warning for a queue that reports no receive limit: one without a policy, or one built with `New`
- A visibility timeout longer than the longest subscriber. Nothing extends the visibility while a subscriber runs; for jobs the loop sets it from the lease
- A receive wait (`Options.ReceiveWait`) of at most 20 seconds, which `Run` checks

### ecsprotect

Sets ECS task scale-in protection while any job runs, and removes it when the last one ends. Protection does not stop Fargate task retirement or Spot interruption; see [internal/ecsprotect/README.md](internal/ecsprotect/README.md).

## Stopping

The library installs no signal handler. Cancel the context given to `Run` on SIGTERM and SIGINT, for example with `signal.NotifyContext`.

- A waiting receive returns at once
- Every running job gets the stop signal through `Task.Stopping`, `Step` and `Parallel`. Its context is not canceled. It finishes the current step, and the loop releases the job and sends it again without counting a failure
- A handler that does not watch the stop signal, such as a short scheduled task, runs to its end
- A subscriber's context is not canceled either, and has no deadline. It finishes the message it has, which is then deleted or kept by its result. A subscriber stopped before it returns leaves its message undeleted: it becomes visible again after the queue's visibility timeout, is handled from the start, and uses one of the receives before the dead-letter queue
- `Run` returns after every running handler returns. There is no time limit

Give the process manager a stop timeout longer than this estimate: the longest of a job's steps, a subscriber and a short scheduled task, plus two `Options.CallTimeout` (10 seconds each by default) for releasing the job and requeueing its message, plus at most one more `CallTimeout` for removing protection, or the protector's own call timeout when that is shorter (10 seconds in `ecsprotect`). A heartbeat running when the handler returns adds up to two more `CallTimeout`. On ECS on Fargate, `stopTimeout` defaults to 30 seconds and is at most 120 seconds; the fixed part of the estimate uses up the default 30 seconds, so set it higher. A process killed before that, by SIGKILL or out of memory, leaves the job to its lease: after the lease runs out, the next worker that receives the message takes the job over and counts one failure.

## Running outside ECS

The loop needs no ECS. Without `ECS_AGENT_URI`, `ecsprotect.FromEnv` returns false; with a nil `Deps.Protector` nothing is protected and `Spec.Protect` is not checked against limits.

- systemd sends SIGKILL after `TimeoutStopSec` (90 seconds unless the manager's `DefaultTimeoutStopSec` says otherwise), and supervisord after `stopwaitsecs` (10 seconds by default). Raise both to the stop timeout above
- A worker stopped by a signal exits with status 0. systemd's `Restart=` defaults to `no`, and supervisord's `autorestart` to `unexpected` with exit code 0 expected; use `Restart=always` and `autorestart=true` to keep workers running
- Stop with SIGTERM or SIGINT, or whatever signal your program turns into the cancellation. A signal it does not handle, such as SIGHUP or SIGQUIT by default, ends the process at once, and the job is not released
- Credentials and region come from the AWS SDK's default chain: environment variables, the shared config files, or an instance role. An EC2 instance profile gives credentials but not the region; set `AWS_REGION`
- Start a scheduled task with `<binary> schedule <name>` from a systemd timer or cron at each period boundary in `Options.Location`. The job ID comes from the period, so a second trigger for the same period is dropped. Without a time the trigger runs the period that contains now; pass the scheduled time to run a missed period
- A systemd timer fires anywhere within `AccuracySec` (1 minute by default) after its calendar time, so a task with a one-minute period can fire in the next period and skip one. Set it to a second:

  ```ini
  [Timer]
  OnCalendar=*:0/1
  AccuracySec=1s
  ```

## Support scope

What the library promises and requires, whatever the drivers:

- Delivery is at least once. A message can be handled twice, so handlers must be idempotent. The library does not record which events a subscriber has handled; `EventKey` only derives the key the subscriber stores
- `Options.Location` must have a fixed offset. A location whose offset changes between 1970 and 2100 is rejected, including one that has since dropped daylight saving time. Stores compare lease times as strings
- With a concurrency above 1 or several queues, handlers, subscribers, the codecs, `Now` and `Rand` must be safe for concurrent use
- A job handler must checkpoint more often than its lease. Past the lease another worker takes the job over, and both run at the same time. A short scheduled task writes no checkpoint, so it must end within the lease given to `AddScheduledFunc` (`Options.Lease` when zero)
- The queue needs a redrive policy and a visibility timeout longer than the longest subscriber, as under [sqsqueue](#sqsqueue)
- A handler that runs past `Timeout` is not stopped; the job is marked overdue in telemetry
- A store that fails uses up the message's receives, and the message can move to the dead-letter queue
- The API may change before v1

Limits of the current drivers. Each of these widens with another driver:

- The only queue driver is for SQS standard queues, which give no ordering. Jobs and events may arrive in any order
- The only persistent store is DynamoDB
- Waits and leases stay within SQS limits. A lease and `RedeliveryMax` are at most 12 hours, a backoff step at most 15 minutes, and `ReceiveWait` at most 20 seconds. A subscriber's `requeueAfter` and the wait for another worker's lease are cut to 15 minutes
- SQS keeps a message hidden for at most 12 hours from its first receive, and extending does not reset that. For a job that runs longer, extending fails with a warning on every heartbeat, and each time another worker receives the message it sends it again for later. The item's lease still keeps the job with its worker, so it runs to the end
- `ecsprotect` protects only tasks started by an ECS service
- The DynamoDB and SQS drivers have been run against LocalStack 4.4.0 only, not against AWS

Rejected on registration (`AddJob`, `Subscribe`, `SubscribePrefix`, `AddScheduledFunc`, `AddScheduledJobs`), by rules that need neither options nor drivers:

- A `Spec` without a handler, with a negative lease, timeout, protection, max errors or backoff step, or with `Protect` shorter than its own `Timeout`
- A short scheduled task without a function or with a negative lease
- A long scheduled task without a kind or a unit lister
- An empty or repeated job kind, overlapping event prefixes, and a key subscribed twice
- A schedule not in the list given to `NewRegistry`, and periods that are not whole minutes dividing a day

Rejected by `New`, which knows the options but opens nothing:

- `Options` with a negative duration or count, or with a `Location` whose offset changes between 1970 and 2100
- A `Deps.Queues` with no queue, a queue without a name or with neither a registry nor a part, a nil registry or one listed twice for a queue, a repeated queue name, a negative concurrency, registries of one queue that share a job kind or a schedule, or a job kind or a schedule on two queues
- A part with no registry, one that takes nothing, or one that names a job kind or schedule its registry lacks or names one twice; a registry listed twice for a queue, whole or as a part; a job kind or schedule of a registry listed in `Parts` that no queue takes
- A job kind that is the trigger kind of a schedule, on its own queue or on another
- Without `Deps.Dispatch`, a long scheduled task whose unit kind no queue handles
- Missing dependencies

Rejected by `Run` and `Once` before they handle a message, once the queues are open:

- Queues that `Deps.OpenQueue` can't open, such as missing ones when the opener checks that they exist (`sqsqueue.Resolve` does). Every configured queue is tried, each within `Options.CallTimeout`, and all that failed are named in one error
- `Spec.Protect` shorter than the timeout taken from `Options`
- A job kind or short scheduled task whose lease, or a backoff step, is longer than the queue driver allows
- `ReceiveWait` or `RedeliveryMax` beyond the queue driver's limits
- `Spec.Protect` outside the protector's limits (ECS: 1 minute to 48 hours), trigger kinds included. Without a protector the limits are not checked
- A listed schedule without a handler
- Periods without a `RunCodec`
- Job kinds or schedules registered after `New`, which the routes of `Trigger` and `Rerun` would miss. `New` keeps its own copy of `Deps.Queues`; event subscriptions may still be added

`Trigger` and `Rerun` reject a missing `RunCodec` and wrong arguments before they touch the store or the queue. `dynamostore.New` also rejects `Options` that `New` would reject.

Rejected at run time, on each message:

- A decoded job whose ID is empty or contains `#`, or whose kind is empty. The loop counts it in `<prefix>.worker.discarded` and deletes it
- A job without a partition, or with meta keys that collide with the store's own attributes. The take fails, the message is retried, and it ends in the dead-letter queue

## Development

```sh
go vet ./...
go test ./...
go test -race -short ./...
GOBWORKER_AWS_ENDPOINT=http://localhost:4566 go test ./internal/dynamostore ./internal/sqsqueue
golangci-lint run
```

Integration tests create and delete their own table and queue at the endpoint. The design and its reasons are in [docs/design.md](docs/design.md).

## License

Apache-2.0
