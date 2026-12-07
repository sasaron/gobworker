# Telemetry and operations

This document says where a failed message or job ends up, which signal shows it, what an operator can do about it, and what to alarm on. An operator is whoever runs a service built on gobworker in production and handles its failures; that may be its developer.

The names of the spans, attributes and counters are listed in the [README](../README.md#telemetry) and are not repeated here. Everything up to [Planned telemetry](#planned-telemetry) describes what the code does now. That last chapter describes changes that are not implemented.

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
  DEC -->|"event"| SUB{"subscriber"}
  SUB -->|"none, or ErrUnreadable"| KEEP
  SUB -->|"nil"| ACK
  SUB -->|"requeueAfter above zero"| REQ["requeue: send again, then delete"]
  SUB -->|"error"| RETRY["retry: extend visibility"]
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

Only `Loop.Run` and `Loop.Once` emit telemetry. `Registry.HandleEvent`, `Loop.Trigger`, `Loop.Rerun` and the store drivers emit none: their caller sees the returned error. `HandleEvent` returns nil for an invalid body, with no log line and no count.

| Question | Signal |
| --- | --- |
| How did a message end? | The `outcome` attribute of the `worker.handle` span |
| Did this receive end the job, and how? | The `job.status` attribute of the `worker.handle` span |
| Did a worker die or stall? | A `worker.job.lease_expired` span, sent when a takeover counts a failure |
| Is a job past its `Timeout`? | A `worker.job.overdue` span and an error log line |
| Are senders writing invalid messages? | The `discarded` counter |
| Are messages getting through only after redelivery? | The `redelivered` counter |

What it does not show:

- A span has no status and no error type, so a handler error, a store failure and a missing handler differ only in the logs
- The five causes of a `requeue` look the same
- There is no duration and no failure count as a metric. Counting outcomes needs a backend that derives metrics from spans
- The `worker.job.overdue` span is sent on every heartbeat past the timeout, so its count is not a number of jobs
- `job.status` is put on the span when a handler returns nil and the item is terminal, without comparing attempts. A handler whose job was taken over can therefore report the status the newer attempt wrote
- A canceling item whose lease ran out is ended as `canceled` without `job.status` on the span

Log messages and keys are not a contract, apart from the few that tests fix. These lines are the ones worth searching for:

| Message | Level | Meaning |
| --- | --- | --- |
| `queue reports no receive limit; a kept message returns for as long as the queue retains it` | Warn | At start: nothing bounds a kept message on this queue |
| `discarded an invalid message` | Error | A message was deleted unhandled |
| `waiting for redelivery` | Warn | `keep`, with the reason |
| `extending visibility; waiting for redelivery` | Warn | `retry`, with the reason and the visibility |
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
| Run a failed job again | `Loop.Rerun(ctx, partition, jobID)`. Only a `failed` job of a kind marked `Rerunnable`; it is sent as a new job whose ID derives from the old one |
| Run a scheduled task again | `<binary> schedule <name> <scheduled time> --attempt <n>` for a failed run, within `RetryWindow`. Pass the scheduled time alone to run a missed period |
| Stop a job | `Cancel` on the store. A job not taken yet gets a `canceled` item. A running one becomes `canceling`, and `Task.Step` ends it as `canceled` at the next step; a handler that never reaches a step or a checkpoint is not stopped |
| Deploy or scale in | Cancel the context given to `Run`. Running jobs are released and sent again without counting a failure; see [Stopping](../README.md#stopping) |
| Empty the dead-letter queue | Fix the cause first, then use the [SQS redrive](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html). A message kept for a missing handler comes straight back until the handler is deployed. A redriven job message is handled as any redelivery: a terminal item deletes it, and an expired lease is taken over |

Not possible today: listing failed jobs, listing running jobs, and finding items left `running` without a message.

## Alarms

Alarm on a single occurrence for a signal that means a bug, and on a rate over a window for a signal that follows load. The span-derived rows need a backend that counts spans by attribute.

| Signal | Source | Threshold | Meaning |
| --- | --- | --- | --- |
| `ApproximateNumberOfMessagesVisible` of the dead-letter queue | SQS | Above 0 | A message was given up |
| `discarded` | Counter | Above 0 | A sender writes invalid messages |
| `outcome` is `keep` | Spans | Above 0 | Only a code fix lets the message through. Earlier than the dead-letter queue |
| `job.status` is `failed` | Spans | One at low volume, a rate at high volume | Someone decides whether to rerun |
| `worker.job.lease_expired` | Spans | A count per window | Workers are dying or stalling |
| `job still running past its timeout` | Logs | Any | A job is overdue |
| `outcome` is `retry`, as a share of all outcomes | Spans | A share over 5 to 15 minutes | The store or the queue is failing. A ticket, not a page |
| `ApproximateAgeOfOldestMessage` of the source queue | SQS | The wait you accept | Backlog |

Three properties of SQS matter here, all from the [SQS developer guide](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html):

- A message moved to the dead-letter queue automatically is not counted in `NumberOfMessagesSent`, which is why the alarm reads [`ApproximateNumberOfMessagesVisible`](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-available-cloudwatch-metrics.html)
- A standard queue expires a message by its first enqueue time, also after the move. Give the dead-letter queue a longer retention than the source queue
- With a `maxReceiveCount` above 3, a message received three times moves to the back of the queue and `ApproximateAgeOfOldestMessage` then reports the next one. A requeue also sends a new message. The age therefore measures untouched backlog only

## Planned telemetry

Nothing in this chapter is implemented. [design.md](design.md) lists metrics for handling time and failure counts, and listing failed jobs, as out of scope; this plan changes that when it lands.

### Metrics and attributes

| Name | Kind | Attributes |
| --- | --- | --- |
| `<prefix>.worker.handle.duration` | Histogram in seconds, one record per received message | service, queue, event_type, job.kind, outcome, error, requeue_reason, last_receive, job.status |
| `<prefix>.job.duration` | Histogram in seconds, one record per ended job | service, job.kind, job.status |
| `<prefix>.worker.lease_expired` | Counter, one per takeover that counts a failure | service, job.kind |
| `<prefix>.worker.overdue` | Counter, once per take | service, job.kind |

Three attributes are new, on the span as well. Their values are closed lists.

| Attribute | Values |
| --- | --- |
| `<prefix>.worker.error` | `handler`, `permanent`, `panic`, `not_terminal`, `store`, `subscriber`, `unreadable`, `no_handler`, `invalid` |
| `<prefix>.worker.requeue_reason` | `later`, `lease_held`, `released`, `backoff`, `canceling` |
| `<prefix>.worker.last_receive` | Present, and `true`, when a `retry` or `keep` ends the last receive the queue allows |

- Failures are counted from the histograms by attribute; there is no separate failure counter
- The two counters exist because a job that never returns records no histogram
- `<prefix>.job.duration` is recorded by the receive that ends the job, and only when the attempt is its own. The canceling item past its lease gets `job.status` too. A job canceled before it was taken records nothing
- No metric carries the job ID or the tenant
- `last_receive` reads the queue's receive limit, `QueueLimits.MaxReceives`, which the drivers report now. On a queue that reports none it is never set

### Semantic conventions

`Options.Semconv`, a bool, adds the OpenTelemetry [messaging conventions](https://github.com/open-telemetry/semantic-conventions/blob/v1.45.0/docs/messaging/messaging-spans.md) to the names above. Off, nothing changes.

- The `worker.handle` span is named `process <queue name>` instead. A filter on the old name stops matching; the library's own attributes stay, so filter on those
- The span gains `messaging.system.name`, `messaging.operation.name` and `messaging.operation.type` (both `process`), `messaging.destination.name`, `messaging.message.id`, and on failure `error.type` and an error status
- Two metrics are added: `messaging.process.duration` and `messaging.client.consumed.messages`
- The queue driver supplies the system name: `aws.sqs` for `sqsqueue`

The conventions are in Development status and have renamed attributes between releases, so the names follow one stated release and are written as literals, not imported. A newer release changes them, and the release notes say so. `OTEL_SEMCONV_STABILITY_OPT_IN` is not read: it is for instrumentations that emitted the conventions of v1.24.0 or earlier. The buckets the conventions advise for `messaging.process.duration` end at 10 seconds, so read long jobs from `<prefix>.job.duration`.

### Listing failed jobs

```go
func (t *Table[M]) Failed(ctx context.Context, service string, since time.Time) iter.Seq2[worker.Item[M], error]
```

A method of the store drivers, as `Cancel` is, and not of the `Store` interface. It yields the jobs the service took that ended `failed` at or after `since`, newest first, each read back so that it is `failed` when returned.

In `dynamostore` the three writes that fail a job also copy the service name into a new attribute, `failed_in`. A global secondary index on `failed_in` and `finished_at`, projecting keys only, then holds failed items alone. The index is the user's to create, as the table is. It costs one index write per failed job and one read per listed job, and adds `dynamodb:Query` to the IAM actions.

- Items that failed before the change are not listed
- A job that was rerun stays listed
- An item past `expires_at` can still appear until DynamoDB deletes it

## Not verified

- The alarm thresholds have not been tried on a running service
- The last receive is the one whose count equals `maxReceiveCount`: the SQS API reference says a message is moved when its count exceeds it, and LocalStack behaves so. It has not been measured on SQS itself
- The charts were rendered with mermaid-cli and read; how GitHub renders them was not checked

## Versions

Versions `go.mod` holds are not listed.

| Subject | Version | Note |
| --- | --- | --- |
| LocalStack | 4.4.0 | The emulator the queue cases ran on |
| OpenTelemetry semantic conventions | v1.45.0 | The release the planned names follow. `messaging.system.name` was `messaging.system` up to v1.44.0 |
