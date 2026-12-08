# Configuration

## Queues and registries

`Deps.Queues` lists the queues that a loop reads. Each `QueueConfig` has a name, a concurrency (zero means 1) and the registries, or the parts of registries, that handle the queue's messages.

`Run` and `Once` open every queue through `Deps.OpenQueue`. They refuse to start if any queue cannot be opened, and they check the job kinds of each queue against the limits of that queue. A missing queue is found at this point only when the opener checks that the queue exists. `sqsqueue.Resolve` checks this. `sqsqueue.New` with a URL does not.

A job kind or a schedule is on one queue only, so every job that the library sends has one destination. A registry that holds only event subscriptions may serve several queues. A job that is sent to a queue that does not take the job's kind is kept until the dead-letter queue takes it. A long scheduled task sends one job per unit, and each of these jobs goes to the queue that handles its kind. Spans and metrics use the same `Options.Prefix` on every queue.

```go
queues := []gobworker.QueueConfig[Job]{
	{Name: "imports", Concurrency: 4, Registries: []*gobworker.Registry[Job]{imports}},
	{Name: "reports", Concurrency: 1, Registries: []*gobworker.Registry[Job]{reports}},
	{Name: "events", Concurrency: 8, Registries: []*gobworker.Registry[Job]{events}},
}
```

In this example, `events` holds only event subscriptions. `imports` and `reports` hold the job kinds and the schedules of their queues.

A queue may also take only a part of a registry, through `Parts`. One registry can then be split over several queues:

```go
queues := []gobworker.QueueConfig[Job]{
	{Name: "job-long", Concurrency: 4, Parts: []gobworker.Part[Job]{{Registry: reg, Jobs: []string{"import"}}}},
	{Name: "event", Concurrency: 16, Parts: []gobworker.Part[Job]{{Registry: reg, Jobs: []string{"plan"}, Schedules: []string{"daily"}, Events: true}}},
}
```

Every job kind and every schedule of a registry that is listed in `Parts` must be on some queue. The event subscriptions of that registry may be on several queues or on no queue.

Several registries on one queue may subscribe to the same event key, or to prefixes that overlap. The loop then handles an event in these steps:

1. Each registry looks the key up on its own. An exact subscription is used before a prefix subscription
2. The loop calls every subscriber that was found, one after another. The order is the queue's `Registries` first and then its `Parts`
3. When a subscriber fails, the loop still calls the subscribers that come after it
4. The loop deletes the message only when every subscriber returns nil. Otherwise the message is delivered again to all of the subscribers, including those that returned nil. Every subscriber must therefore be idempotent

The first failure in that order decides whether the loop extends the message's visibility or leaves it as it is. When no subscriber fails, the longest `requeueAfter` that a subscriber returned sends the message again, once. Because the subscribers of one key run one after another, the queue's visibility timeout and the stop timeout have to cover all of them together, not only the longest one.

`Run` starts as many workers on a queue as the queue's concurrency. Each worker receives one message and handles it to the end. A queue therefore never handles more messages at once than its concurrency, and a queue whose workers are busy with long jobs does not hold up the other queues. With several workers, handlers, subscribers, the codecs, `Now` and `Rand` are called from several goroutines at once.

`Loop.Once` handles one message, as one turn of a `Run` worker does. `Once` needs a loop with one queue and refuses a loop with several queues. Tests use `Once` to step a loop. `Registry.Spec` returns a job kind as it was registered, for example to read `Rerunnable`.

`Deps.Now` defaults to `time.Now`, and `Deps.Logger` defaults to `slog.Default()`. `TracerProvider` and `MeterProvider` default to the global providers. Tests can run the loop on `memqueue` and `memstore` with a fake clock.

## Options

Build one `Options` value. Pass the same value to the loop (`Deps.Options`) and to the store driver (`dynamostore.New`). A field that is zero takes the default in the table below. A negative duration or count is rejected. `Run` and `Once` fill the `Spec` fields that were left zero from `Deps.Options`. `Registry.Spec` still returns those fields as they were registered.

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
- `Heartbeat` must be shorter than `Lease`. The loop sets a message's visibility from the lease and extends the visibility only on a heartbeat. `Heartbeat` is not compared with a `Spec.Lease` or with the lease of a short scheduled task
- `RedeliveryBase` is the visibility of a message that the loop keeps after a transient failure. The visibility doubles with each receive, up to `RedeliveryMax`. Below that cap it is jittered by 10%
- `CallTimeout` bounds each call that the loop makes itself: the store, queue and protector calls, the `Finalize` and `Finish` of the scheduled-task handlers, each `Dispatch` of a unit, each `OpenQueue` call, and the calls of `Trigger` and `Rerun`. A call that a handler makes through `Task` uses the handler's context

## Telemetry

Metric names and span attributes start with `Options.Prefix`:

- Counters `<prefix>.worker.discarded`, `<prefix>.worker.redelivered`, `<prefix>.worker.lease_expired` (a takeover that counts a failure) and `<prefix>.worker.overdue` (once per take of a job past its timeout)
- Histograms in seconds: `<prefix>.worker.handle.duration`, with one record per received message, and `<prefix>.job.duration`, which measures from a job's first take to its end
- Attributes `<prefix>.worker.service`, `.worker.queue` (the configured queue name), `.worker.event_type`, `.worker.receive_count` (an integer) and `.worker.outcome` (`ack`, `requeue`, `keep` or `retry`)
- Attributes `<prefix>.worker.error` (`handler`, `permanent`, `panic`, `not_terminal`, `store`, `subscriber`, `unreadable`, `no_handler`, `invalid` or `taken_over`) and `.worker.requeue_reason` (`later`, `lease_held`, `released`, `backoff` or `canceling`)
- The flag `.worker.last_receive`, which is set on a `retry` or `keep` at the last receive that the queue allows
- Attributes `<prefix>.job.kind`, `.job.id` and `.job.status`, and the flags `.job.lease_expired` and `.job.overdue` (always `true` when present)
- `.worker.handle.duration` carries the service, queue, event type, job kind, outcome, error, requeue reason, last-receive flag and job status. `.job.duration` carries the service, job kind and job status. Neither histogram carries the job ID

`Options.Semconv` adds the OpenTelemetry messaging conventions of v1.45.0. These conventions are in development, and a later release may rename them:

- The handle span is named `process <queue name>` instead of `worker.handle`. It gains `messaging.system.name` (from the queue driver, `aws.sqs` for `sqsqueue`), `messaging.operation.name` and `messaging.operation.type` (both `process`), `messaging.destination.name` (the configured queue name) and `messaging.message.id`
- A receive with `.worker.error` also gets `error.type` with the same value, and its span gets an error status
- The metrics `messaging.process.duration` and `messaging.client.consumed.messages` are added
- `Run` rejects `Semconv` on a queue that reports no messaging system

Spans are named `worker.handle`, `worker.job.lease_expired` and `worker.job.overdue`. Logs use `log/slog` with snake_case keys. [operability.md](operability.md) explains what each signal means for an operator and what to alarm on.
