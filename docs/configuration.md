# Configuration

## Queues and registries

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

`Loop.Once` handles one message, as one turn of a `Run` worker does, on a loop of one queue; tests step a loop with it. `Registry.Spec` returns a kind as registered, for example to read `Rerunnable`.

`Deps.Now` and `Deps.Logger` default to `time.Now` and `slog.Default()`, and `TracerProvider` and `MeterProvider` to the global ones. Tests can run the loop on `memqueue` and `memstore` with a fake clock.

## Options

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

## Telemetry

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

Spans are named `worker.handle`, `worker.job.lease_expired` and `worker.job.overdue`. Logs use `log/slog` with snake_case keys. What each signal means for an operator, and what to alarm on, is in [operability.md](operability.md).
