# Telemetry and operations

This document explains where a failed message or a failed job ends up, which signal shows the failure, what an operator can do about it, and what to alarm on. An operator is whoever runs a service built on gobworker in production and handles its failures. That person may be the service's developer.

The names of the spans, attributes, counters and histograms are listed under [Telemetry](configuration.md#telemetry) and are not repeated here. Everything in this document describes what the code does now.

## Where a failure stays

A failure that can be written to the job item stays in the item. A failure that has no item, or that could not be written to an item, stays wherever the queue puts a message that it gives up on. With SQS, that place is the dead-letter queue of the redrive policy. An invalid message leaves a log line and a count.

| Failure | What the loop does | Where it stays |
| --- | --- | --- |
| Handler error | Counts a failure and sends the message again after the backoff | The item, which is `failed` at `MaxErrors` |
| `Permanent` error | Fails the job at once | The item |
| Handler panic | The same as for a handler error | The item |
| Worker killed | The next worker takes the job over after the lease and counts one failure | The item |
| Stop signal | Releases the job and sends the message again, and counts nothing | Nowhere |
| Store or queue call fails | `retry` | The dead-letter queue, once the receives are used up |
| Subscriber error | `retry` | The dead-letter queue |
| Unreadable body, no handler or no subscriber | `keep` | The dead-letter queue |
| Handler returns nil without ending the item | `keep`. After the lease, the next receive takes the job over, counts a failure and runs the handler again | The item, or the dead-letter queue when the receives are used up first |
| Invalid content (`ErrInvalid`) | Deletes the message | A log line and the `discarded` counter |

An event has no item. An event whose subscriber keeps failing is therefore found only in the dead-letter queue.

Whether the receives are ever used up depends on the queue. At start, `Run` logs a warning for a queue that reports no receive limit, such as an SQS queue without a redrive policy. On such a queue, a message that the loop keeps comes back until the queue's retention ends. `Run` logs another warning when the driver could not read the limit, for example when the worker's role lacks `sqs:GetQueueAttributes`. The loop then cannot tell whether the queue has a limit.

With the defaults, a job fails for good at its fifth failure, after backoffs of 1, 2, 4 and 8 minutes. That is about 15 minutes after the first failure. An outage of something that the handler calls, if it lasts longer than that, leaves `failed` items. Someone then has to run those jobs again.

### How a received message ends

A received message ends in one of four outcomes, or it is discarded. The first chart covers decoding and events. The second chart covers jobs.

```mermaid
flowchart LR
  RCV["receive"] --> DEC{"Decode"}
  DEC -->|"ErrInvalid"| DISC["discard: delete and count"]
  DEC -->|"other error"| KEEP["keep: do nothing"]
  DEC -->|"drop"| ACK["ack: delete"]
  DEC -->|"job"| JOB["job (next chart)"]
  DEC -->|"event"| SUB{"subscribers, one per registry"}
  SUB -->|"none, or first error is ErrUnreadable"| KEEP
  SUB -->|"all nil"| ACK
  SUB -->|"all nil, a requeueAfter above zero"| REQ["requeue: send again, then delete"]
  SUB -->|"first error is another error"| RETRY["retry: extend visibility"]
  RETRY -->|"receives used up"| DL[("dead-letter queue")]
  KEEP -->|"receives used up"| DL
```

```mermaid
flowchart LR
  JOB["job"] --> KIND{"handler for the kind"}
  KIND -->|"none"| KEEP["keep: do nothing"]
  KIND -->|"found"| TAKE{"take the item"}
  TAKE -->|"store error"| RETRY["retry: extend visibility"]
  TAKE -->|"terminal, or canceling past its lease"| ACK["ack: delete"]
  TAKE -->|"another worker holds the lease"| REQ["requeue: send again, then delete"]
  TAKE -->|"takeover reaches the failure limit"| FAILED["item failed, then ack"]
  TAKE -->|"taken"| RUN{"handler returns"}
  RUN -->|"nil, item terminal"| ACK
  RUN -->|"nil, item not terminal"| KEEP
  RUN -->|"ErrReleased"| REQ
  RUN -->|"error under the limit"| REQ
  RUN -->|"Permanent, or the limit"| FAILED
  RUN -->|"result can't be written"| RETRY
  RETRY -->|"receives used up"| DL[("dead-letter queue")]
  KEEP -->|"receives used up"| DL
```

A `requeue` has five causes:

- A subscriber asked to be called again later
- Another worker holds the lease
- The job was released on the stop signal
- A handler error waits for its backoff
- A handler failed while the job was being canceled

### The states of an item

The store's conditional writes decide every transition.

```mermaid
stateDiagram-v2
  [*] --> running: Take
  [*] --> canceled: Cancel, no item yet
  running --> running: Checkpoint, Release, Retake, Fail under the limit
  running --> canceling: Cancel
  running --> finalizing: Finalize
  finalizing --> finalizing: Release, Fail under the limit
  finalizing --> running: Retake after the lease
  finalizing --> succeeded: Finish
  running --> failed: Fail at the limit or Permanent, Retake at the limit
  finalizing --> failed: Fail at the limit or Permanent, Retake at the limit
  canceling --> canceling: Checkpoint, Release, Fail
  canceling --> canceled: MarkCanceled, CancelExpired
  succeeded --> [*]: expires_at
  failed --> [*]: expires_at
  canceled --> [*]: expires_at
```

Two things follow for an operator:

- An item that is not terminal has no `expires_at`. If the item's message is gone, the item stays `running` and nothing lists it. A message can be gone because it moved to the dead-letter queue, passed the queue's retention or was deleted by hand
- After the lease runs out, another worker takes the job over, and both handlers run. The item is protected, because the old handler's writes fail with `ErrConflict`. What the handlers do elsewhere is not protected

## What the telemetry shows

Only `Loop.Run` and `Loop.Once` emit telemetry. `Registry.HandleEvent`, `Loop.Trigger`, `Loop.Rerun` and the store drivers emit none, and their caller sees the error that they return. For an invalid body, `HandleEvent` returns an error that wraps `ErrInvalid`, so that its caller can count the message and drop it. A missing subscriber and a subscriber that asks to be called again later are returned as plain errors, and the caller cannot tell them apart from a failure.

Every received message gives one `worker.handle` span and one record in the `worker.handle.duration` histogram. The span and the record carry the same attributes. A job that has ended gives one record in `job.duration`.

| Question | Signal |
| --- | --- |
| How did a message end? | The `outcome` attribute |
| What went wrong? | The `error` attribute, absent when nothing did |
| Why was it sent again? | The `requeue_reason` attribute |
| Is the queue about to give the message up? | The `last_receive` attribute, on a `retry` or `keep` at the last receive the queue allows |
| Did this receive end the job, and how? | The `job.status` attribute |
| How long does handling take? | `worker.handle.duration`, in seconds per received message |
| How long does a job take from its first take to its end? | `job.duration`, in seconds |
| Did a worker die or stall? | The `worker.lease_expired` counter, one per takeover that counts a failure |
| Is a job past its `Timeout`? | The `worker.overdue` counter, once per take, and an error log line |
| Are senders writing invalid messages? | The `discarded` counter |
| Are messages getting through only after redelivery? | The `redelivered` counter |

The values of `error` and `requeue_reason` are closed lists.

| Attribute | Values |
| --- | --- |
| `error` | `handler`, `permanent`, `panic`, `not_terminal`, `store`, `subscriber`, `unreadable`, `no_handler`, `invalid`, `taken_over` |
| `requeue_reason` | `later`, `lease_held`, `released`, `backoff`, `canceling` |

How to read them:

- Failures have no counter of their own. Count the records of a histogram by `error` or by `job.status`
- `taken_over` marks the receive of a handler whose job another worker took over. Either the handler's write was refused, or the handler returned without ending the item. A receive that loses a takeover to another worker has `taken_over` too. `taken_over` follows a lease expiry and is not the handler's own fault, so leave it out of the `keep` and `retry` alarms
- A job that a takeover fails at the failure limit has `job.status` `failed` and no `error`. The lease expiry is counted in `worker.lease_expired`
- The failure reason of a job that a takeover failed is `gobworker: lease ran out before the attempt ended`. When the reason is a handler's error, that error was the last failure
- `worker.lease_expired` also counts the takeovers of a job whose handler returned nil without ending the item. Look for `error` `not_terminal` before you look for dying workers
- A panic outside a handler, for example in a codec or a driver, is recorded as `keep` with `error` `panic`
- A job that never returns records no histogram. This is why `worker.lease_expired` and `worker.overdue` are counters
- `job.duration` and `job.status` come from the receive that ended the job. A handler whose job was taken over reports neither. When a canceling job ends after its lease, only the worker that received the message again reports it. A job that was canceled before it was taken records nothing
- `last_receive` needs the queue to report a receive limit. On a queue that reports no limit, or whose limit the driver could not read, `last_receive` is never set
- No metric carries the job ID or the tenant. The spans carry both
- The `worker.job.overdue` span is sent on every heartbeat past the timeout, so count jobs with the counter
- A span has no error status. Filter on the `error` attribute

Log messages and keys are not a contract, apart from the few that tests fix. These are the lines worth searching for:

| Message | Level | Meaning |
| --- | --- | --- |
| `queue reports no receive limit; a kept message returns for as long as the queue retains it` | Warn | At start: nothing bounds a kept message on this queue |
| `queue's receive limit is unknown; the last receive is not marked, and a queue without a limit is not reported` | Warn | At start: the driver could not read the limit, with the reason |
| `discarded an invalid message` | Error | A message was deleted unhandled |
| `waiting for redelivery` | Warn | `keep`, with the reason |
| `extending visibility; waiting for redelivery` | Warn | `retry`, with the reason and the visibility |
| `another subscriber failed too` | Warn | A subscriber of another registry failed after the one that settled the message, with its error |
| `another subscriber can't read the body` | Warn | The same, for `ErrUnreadable` |
| `job handler failed` | Warn | A handler error, with the failure count |
| `failures reached the limit` | Warn | A takeover failed the job |
| `job still running past its timeout` | Error | Overdue, on every heartbeat |
| `lease expired and is not extended; stopping visibility extension` | Error | The handler stopped checkpointing. If it writes a checkpoint before another worker takes the job over, the extension and the protection resume |
| `another worker took the job over` | Warn | This worker's writes will now fail |
| `released the job on stop signal` | Info | A deploy or scale-in handed the job on |
| `handler panicked` | Error | With the stack |

## What an operator can do

- To read one job, call `Get` on the store with the partition and the job ID. The item shows the status, the failure reason, the progress, the attempt and the lease
- To list the failed jobs, call `Failed` on the store with the service and a time. `Failed` lists the jobs that failed at or after that time, newest first. With `dynamostore`, `Failed` needs the index `failed`; see [dynamostore](deployment.md#dynamostore). A job that failed before the driver wrote `failed_in` is not listed, and a job that was rerun stays listed
- To run a failed job again, call `Loop.Rerun(ctx, partition, jobID)`. `Rerun` accepts only a `failed` job of a kind that is marked `Rerunnable`. The job is sent as a new job whose ID is derived from the old ID
- To repeat a failed run of a scheduled task, use `<binary> schedule <name> <scheduled time> --attempt <n>` within `RetryWindow`. This works only for a period of a day. A failed run of a shorter period cannot be repeated. To run a missed period, pass only the scheduled time
- To stop a job, call `Cancel` on the store. A job that no worker has taken yet gets a `canceled` item. A running job becomes `canceling`, and `Task.Step` ends it as `canceled` at the next step. A handler that never reaches a step or a checkpoint is not stopped
- To deploy or scale in, cancel the context that was given to `Run`. Running jobs are released and sent again without counting a failure; see [Stopping](deployment.md#stopping)
- To empty the dead-letter queue, fix the cause first, and then use the [SQS redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html). A message that was kept for a missing handler comes back at once until the handler is deployed. A redriven job message is handled like any redelivery: a terminal item deletes the message, and an expired lease is taken over

Two things are not possible today: listing the running jobs, and finding items that were left `running` without a message.

## Alarms

For a signal that means a bug, alarm on a single occurrence. For a signal that follows load, alarm on a rate over a window. A count by attribute is a count of `worker.handle.duration` records, or of `job.duration` records for `job.status`.

| Signal | Source | Threshold | Meaning |
| --- | --- | --- | --- |
| `last_receive` is `true` | `worker.handle.duration` | Above 0 | A message is about to be given up |
| `ApproximateNumberOfMessagesVisible` of the dead-letter queue | SQS | Above 0 | A message was given up |
| `outcome` is `keep`, `error` other than `taken_over` | `worker.handle.duration` | Above 0 | Only a code fix lets the message through. `error` says which fix |
| `discarded` | Counter | Above 0 | A sender writes invalid messages |
| `job.status` is `failed` | `job.duration` | One at low volume, a rate at high volume | Someone lists the failed jobs and decides whether to rerun |
| `worker.overdue` | Counter | Above 0 | A job is past its timeout |
| `worker.lease_expired` | Counter | A count per window | Workers are dying or stalling |
| `outcome` is `retry` with `error` `store`, as a share of all outcomes | `worker.handle.duration` | A share over 5 to 15 minutes | The store or the queue is failing. A ticket, not a page |
| `requeue_reason` is `released` | `worker.handle.duration` | Watch only | Jobs handed on by a deploy or scale-in |
| `ApproximateAgeOfOldestMessage` of the source queue | SQS | The wait you accept | Backlog |

Three properties of SQS matter here. All three are from the [SQS developer guide](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html):

- A message that is moved to the dead-letter queue automatically is not counted in `NumberOfMessagesSent`. This is why the alarm reads [`ApproximateNumberOfMessagesVisible`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-available-cloudwatch-metrics.html)
- A standard queue expires a message by the time of its first enqueue, and this also holds after the move. Give the dead-letter queue a longer retention than the source queue
- With a `maxReceiveCount` above 3, a message that was received three times moves to the back of the queue, and `ApproximateAgeOfOldestMessage` then reports the next message. A requeue also sends a new message. The age therefore measures untouched backlog only

## The OpenTelemetry messaging conventions

`Options.Semconv` adds the OpenTelemetry [messaging conventions](https://github.com/open-telemetry/semantic-conventions/blob/v1.45.0/docs/messaging/messaging-spans.md) to the library's own names. `Semconv` is off by default. When it is off, none of the following is emitted.

- The `worker.handle` span is named `process <queue name>` instead. A filter on the old name stops matching. The library's own attributes stay, so filter on those
- The span gains `messaging.system.name`, `messaging.operation.name` and `messaging.operation.type` (both `process`), `messaging.destination.name` (the configured queue name) and `messaging.message.id`
- A receive with an `error` attribute also gets `error.type` with the same value, and its span gets an error status
- Two metrics are added: `messaging.process.duration` and `messaging.client.consumed.messages`. They carry the operation name, the system name, the destination name and `error.type`
- The queue driver supplies the system name, which is `aws.sqs` for `sqsqueue`. `Run` refuses to start with `Semconv` on a queue that reports no system name

The conventions are in Development status, and their attributes have been renamed between releases. The library therefore follows the names of one release and writes them as literals instead of importing them. Moving to a newer release changes the names, and the release notes say so. The library does not read `OTEL_SEMCONV_STABILITY_OPT_IN`. That variable is for instrumentations that emitted the conventions of v1.24.0 or earlier. The buckets that the conventions advise for `messaging.process.duration` end at 10 seconds, so read long jobs from `job.duration`.

## Not verified

- The alarm thresholds have not been tried on a running service
- `Failed` was run against LocalStack, where the index is up to date at once. How far the index of DynamoDB itself trails the table has not been measured
- The last receive is taken to be the receive whose count equals `maxReceiveCount`. The SQS API reference says that a message is moved when its count exceeds `maxReceiveCount`, and LocalStack behaves that way. This has not been measured on SQS itself
- The charts were rendered with mermaid-cli and read. How GitHub renders them was not checked

## Versions

Versions that `go.mod` holds are not listed.

| Subject | Version | Note |
| --- | --- | --- |
| LocalStack | 4.4.0 | The emulator the queue cases ran on |
| OpenTelemetry semantic conventions | v1.45.0 | The release the names of `Options.Semconv` follow. `messaging.system.name` was `messaging.system` up to v1.44.0 |
