# Telemetry and operations

This document says where a failed message or job ends up, which signal shows it, what an operator can do about it, and what to alarm on. An operator is whoever runs a service built on gobworker in production and handles its failures; that may be its developer.

The names of the spans, attributes, counters and histograms are listed under [Telemetry](configuration.md#telemetry) and are not repeated here. Everything here describes what the code does now.

## Where a failure stays

A failure that can be written to the job item stays in the item. A failure that has no item, or that could not be written to one, stays wherever the queue puts a message it gives up on; with SQS that is the dead-letter queue of the redrive policy. An invalid message leaves a log line and a count.

| Failure | What the loop does | Where it stays |
| --- | --- | --- |
| Handler error | Counts a failure and sends the message again after the backoff | The item, `failed` at `MaxErrors` |
| `Permanent` error | Fails the job at once | The item |
| Handler panic | As a handler error | The item |
| Worker killed | The next worker takes the job over after the lease and counts one failure | The item |
| Stop signal | Releases the job and sends the message again; counts nothing | Nowhere |
| Store or queue call fails | `retry` | The dead-letter queue, once the receives are used up |
| Subscriber error | `retry` | The dead-letter queue |
| Unreadable body, no handler, no subscriber, or a handler that returns nil without ending the item | `keep` | The dead-letter queue |
| Invalid content (`ErrInvalid`) | Deletes the message | A log line and the `discarded` counter |

An event has no item, so an event whose subscriber keeps failing is found only in the dead-letter queue.

Whether the receives are ever used up depends on the queue. `Run` logs a warning at start for a queue that reports no receive limit, such as an SQS queue without a redrive policy; there, a message the loop keeps comes back until the queue's retention ends.

With the defaults, a job fails for good at its fifth failure, after backoffs of 1, 2, 4 and 8 minutes: about 15 minutes after the first one. An outage of something the handler calls that lasts longer leaves `failed` items, which someone then has to run again.

### How a received message ends

A received message ends in one of four outcomes, or is discarded. The first chart covers decoding and events, the second jobs.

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

A `requeue` has five causes: a subscriber asked to be called again later, another worker holds the lease, the job was released on the stop signal, a handler error waits for its backoff, or a handler failed while the job was being canceled.

### The states of an item

The store's conditional writes decide every transition.

```mermaid
stateDiagram-v2
  [*] --> running: Take
  [*] --> canceled: Cancel, no item yet
  running --> running: Checkpoint, Release, Retake, Fail under the limit
  running --> canceling: Cancel
  running --> finalizing: Finalize
  finalizing --> finalizing: Fail under the limit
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

Two things follow for an operator.

- An item that is not terminal has no `expires_at`. If its message is gone, because it moved to the dead-letter queue, passed the queue's retention or was deleted by hand, the item stays `running` and nothing lists it
- Past the lease another worker takes the job over and both handlers run. The item is protected, since the old handler's writes fail with `ErrConflict`; what the handlers do elsewhere is not

## What the telemetry shows

Only `Loop.Run` and `Loop.Once` emit telemetry. `Registry.HandleEvent`, `Loop.Trigger`, `Loop.Rerun` and the store drivers emit none: their caller sees the returned error. `HandleEvent` returns an error wrapping `ErrInvalid` for an invalid body, for its caller to count and drop. A missing subscriber and a subscriber that asks to be called later come back as plain errors, which the caller cannot tell from a failure.

Every received message gives one `worker.handle` span and one record in the `worker.handle.duration` histogram, with the same attributes on both. An ended job gives one record in `job.duration`.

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
- `taken_over` marks the receive of a handler whose job another worker took over: its write was refused, or it returned without ending the item. It follows a lease expiry and is no fault of its own, so leave it out of the `keep` and `retry` alarms
- A job that a takeover fails at the failure limit has `job.status` `failed` and no `error`: the lease expiry is counted in `worker.lease_expired`
- A panic outside a handler, as in a codec or a driver, is recorded as `keep` with `error` `panic`
- A job that never returns records no histogram, which is why `worker.lease_expired` and `worker.overdue` are counters
- `job.duration` and `job.status` come from the receive that ended the job. A handler whose job was taken over reports neither, and a job canceled before it was taken records nothing
- `last_receive` needs the queue to report a receive limit. On a queue that reports none it is never set
- No metric carries the job ID or the tenant; the spans do
- The `worker.job.overdue` span is sent on every heartbeat past the timeout, so count jobs with the counter
- A span has no error status; filter on the `error` attribute

Log messages and keys are not a contract, apart from the few that tests fix. These lines are the ones worth searching for:

| Message | Level | Meaning |
| --- | --- | --- |
| `queue reports no receive limit; a kept message returns for as long as the queue retains it` | Warn | At start: nothing bounds a kept message on this queue |
| `discarded an invalid message` | Error | A message was deleted unhandled |
| `waiting for redelivery` | Warn | `keep`, with the reason |
| `extending visibility; waiting for redelivery` | Warn | `retry`, with the reason and the visibility |
| `another subscriber failed too` | Warn | A subscriber of another registry failed after the one that settled the message, with its error |
| `another subscriber can't read the body` | Warn | The same, for `ErrUnreadable` |
| `job handler failed` | Warn | A handler error, with the failure count |
| `failures reached the limit` | Warn | A takeover failed the job |
| `job still running past its timeout` | Error | Overdue, on every heartbeat |
| `lease expired and is not extended; stopping visibility extension` | Error | The handler stopped checkpointing |
| `another worker took the job over` | Warn | This worker's writes will now fail |
| `released the job on stop signal` | Info | A deploy or scale-in handed the job on |
| `handler panicked` | Error | With the stack |

## What an operator can do

| Need | How |
| --- | --- |
| Read one job | `Get` on the store with the partition and the job ID: status, failure reason, progress, attempt and lease |
| List the failed jobs | `Failed` on the store with the service and a time: the jobs that failed at or after it, newest first. With `dynamostore` it needs the index `failed`; see [dynamostore](deployment.md#dynamostore). A job that failed before the driver wrote `failed_in` is not listed, and a rerun job stays listed |
| Run a failed job again | `Loop.Rerun(ctx, partition, jobID)`. Only a `failed` job of a kind marked `Rerunnable`; it is sent as a new job whose ID derives from the old one |
| Run a scheduled task again | `<binary> schedule <name> <scheduled time> --attempt <n>` for a failed run, within `RetryWindow`. Pass the scheduled time alone to run a missed period |
| Stop a job | `Cancel` on the store. A job not taken yet gets a `canceled` item. A running one becomes `canceling`, and `Task.Step` ends it as `canceled` at the next step; a handler that never reaches a step or a checkpoint is not stopped |
| Deploy or scale in | Cancel the context given to `Run`. Running jobs are released and sent again without counting a failure; see [Stopping](deployment.md#stopping) |
| Empty the dead-letter queue | Fix the cause first, then use the [SQS redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html). A message kept for a missing handler comes straight back until the handler is deployed. A redriven job message is handled as any redelivery: a terminal item deletes it, and an expired lease is taken over |

Not possible today: listing running jobs, and finding items left `running` without a message.

## Alarms

Alarm on a single occurrence for a signal that means a bug, and on a rate over a window for a signal that follows load. Counts by attribute are counts of `worker.handle.duration` records, or of `job.duration` records for `job.status`.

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

Three properties of SQS matter here, all from the [SQS developer guide](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html):

- A message moved to the dead-letter queue automatically is not counted in `NumberOfMessagesSent`, which is why the alarm reads [`ApproximateNumberOfMessagesVisible`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-available-cloudwatch-metrics.html)
- A standard queue expires a message by its first enqueue time, also after the move. Give the dead-letter queue a longer retention than the source queue
- With a `maxReceiveCount` above 3, a message received three times moves to the back of the queue and `ApproximateAgeOfOldestMessage` then reports the next one. A requeue also sends a new message. The age therefore measures untouched backlog only

## The OpenTelemetry messaging conventions

`Options.Semconv` adds the OpenTelemetry [messaging conventions](https://github.com/open-telemetry/semantic-conventions/blob/v1.45.0/docs/messaging/messaging-spans.md) to the library's own names. Off, which is the default, none of this is emitted.

- The `worker.handle` span is named `process <queue name>` instead. A filter on the old name stops matching; the library's own attributes stay, so filter on those
- The span gains `messaging.system.name`, `messaging.operation.name` and `messaging.operation.type` (both `process`), `messaging.destination.name` (the configured queue name) and `messaging.message.id`
- A receive with an `error` attribute also gets `error.type` with the same value, and the span an error status
- Two metrics are added: `messaging.process.duration` and `messaging.client.consumed.messages`, with the operation name, the system name, the destination name and `error.type`
- The queue driver supplies the system name: `aws.sqs` for `sqsqueue`. `Run` refuses to start with `Semconv` on a queue that reports none

The conventions are in Development status and have renamed attributes between releases, so the names follow one release and are written as literals, not imported. Moving to a newer release changes them, and the release notes say so. `OTEL_SEMCONV_STABILITY_OPT_IN` is not read: it is for instrumentations that emitted the conventions of v1.24.0 or earlier. The buckets the conventions advise for `messaging.process.duration` end at 10 seconds, so read long jobs from `job.duration`.

## Not verified

- The alarm thresholds have not been tried on a running service
- `Failed` was run against LocalStack, where the index is up to date at once. How far the index of DynamoDB itself trails the table was not measured
- The last receive is the one whose count equals `maxReceiveCount`: the SQS API reference says a message is moved when its count exceeds it, and LocalStack behaves so. It has not been measured on SQS itself
- The charts were rendered with mermaid-cli and read; how GitHub renders them was not checked

## Versions

Versions `go.mod` holds are not listed.

| Subject | Version | Note |
| --- | --- | --- |
| LocalStack | 4.4.0 | The emulator the queue cases ran on |
| OpenTelemetry semantic conventions | v1.45.0 | The release the names of `Options.Semconv` follow. `messaging.system.name` was `messaging.system` up to v1.44.0 |
