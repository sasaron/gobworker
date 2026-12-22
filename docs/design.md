# Design

## Background and problem

A service that runs work in the background needs three things that a plain queue consumer does not give:

- A job can run for hours, which is longer than a message's visibility. A deploy or a scale-in can also stop the process in the middle of the job
- A message is delivered at least once, so the same job request can arrive twice. Two workers must not run the same job at the same time
- After the message is gone, someone still has to see whether a job is running, finished or failed, and how far it got

gobworker puts the state of each job in an item of a key-value store, and uses the queue only to deliver requests. The item decides who runs the job. The message only wakes a worker up.

## Goals and scope

Goals:

- Run long jobs with a lease, progress checkpoints, cancellation, takeover after a crash, retries with backoff and a failure limit
- Run event subscribers and scheduled tasks from the same queue and process
- Keep the stored item and the telemetry names stable, so that other programs and dashboards can read them
- Keep the library free of any one application's message format, tenancy or ID scheme

Out of scope:

- Ordering of messages
- Stores other than DynamoDB, and queues other than SQS, beyond the in-memory drivers
- Stopping a handler that runs past its timeout
- A forced stop, which would release a running job and return once a stop deadline passes
- Listing items that are stuck without a message, and listing running jobs
- Continuing the sender's trace
- Uniqueness by arguments and period at send time
- Priorities, rate limits, batch completion and workflows
- Delays over the queue's maximum, and cron expressions for schedules
- A lease per long scheduled task (`AddScheduledJobs`). Its trigger job takes `Options.Lease`
- Publishing events, and verifying who sent a message
- Storing or checking which events a subscriber has handled. `EventKey` derives the key, and the application stores it
- In `cloudevent`: binary data, the JSON batch format, optional attributes other than `datacontenttype`, extension attributes, and unwrapping Amazon SNS notifications
- FIFO queues

## Assumptions and constraints

- The library uses the Go, aws-sdk-go-v2 and OpenTelemetry versions in `go.mod`. CI also runs the latest stable Go
- The queue delivers at least once and may reorder messages. Handlers must be idempotent
- `cloudevent` follows CloudEvents 1.0.2: the core specification and its JSON event format
- The store has conditional writes on one item and strongly consistent reads
- The clocks of the workers are synchronized. A worker compares a lease that another worker wrote with its own clock, so a clock that is ahead takes a job over early, and a clock that is behind takes it over late
- The store compares lease times as strings. `Options.Location` must therefore have a fixed offset (no change between 1970 and 2100), and every writer must use the same location
- Other programs read the DynamoDB attributes, the metric names, and the attribute names and their values. Tests fix these with literal values, and they change only as a breaking change

## Overview

```mermaid
flowchart LR
  P[Producer] -->|job or event body| Q[(Queue)]
  S[Scheduler: Trigger] -->|job body| Q
  Q --> L[Loop]
  L -->|Decode| C[Codec]
  L -->|Take, Retake, Checkpoint, Finish| ST[(Store)]
  L -->|job| H[Handler]
  L -->|event| SUB[Subscriber func]
  L -->|Protect, Unprotect| PR[Protector]
```

The core is four packages under `internal/`:

- `job` holds what the loop, the drivers and the applications share: the job item and its states, `Spec`, `Task`, `Options`, and the interfaces of the queue, the store, the protector and the codecs.
- `registry` holds the `Registry` and the checks of which queue handles each job kind and schedule.
- `telemetry` holds the names of the metrics and the span attributes, and creates the metrics.
- `worker` holds the loop, the dispatcher, `Trigger` and `Rerun`.

`worker` imports the other three, `registry` imports `job`, and `job` and `telemetry` import no package of this module. A driver therefore depends on the contracts and not on the loop. No core package imports an AWS module. The drivers live in `internal/dynamostore`, `internal/sqsqueue`, `internal/ecsprotect`, `internal/memqueue` and `internal/memstore`. A driver imports only `internal/job`, the standard library and external modules. Queue limits reach the loop through `Queue.Limits`, and protection limits reach it through `Protector.Limits`. They are not constants in the core packages.

Callers import `pkg/gobworker` and one package per driver under `pkg/`. These packages hold only type aliases, constants, variables and one-line functions that call `internal/`. They export only what callers need, plus the types that appear in those declarations.

An alias is the same type as the type that it names. The internal types therefore keep unexported every method that callers do not call (`Options.validate`, `QueueLimits.allows`, `Registry.subscriber`). What another internal package needs is a package function that `pkg/` does not forward, such as `job.ValidateKey`, `job.ResolveOptions` and `job.ClaimOf`. Callback contracts are plain function types (`Spec.Handler`, the function given to `Subscribe`, `AddScheduledFunc` and `AddScheduledJobs`, `Deps.Dispatch`, `Deps.Now`), so they need no exported names.

`internal/cloudevent` is forwarded by `pkg/cloudevent`. It is not a part of the loop, and it is not a driver. A `Codec` may call it to read events as CloudEvents, and nothing else in the library imports it. Its `Event` is one `Identified` value among others. The key function, `EventKey`, is in `internal/job`.

The loop's own timings are `Options` fields too: `ReceiveWait`, `ReceiveRetry`, `RedeliveryMax` and `CallTimeout`. The queue bounds two of them, `ReceiveWait` and `RedeliveryMax`. `Run` checks these two against `QueueLimits`, which the driver returns together with its bounds for the delay and the visibility. `QueueLimits.MaxReceives` is the number of times that the queue lets a message be received before the queue gives the message up. `sqsqueue` reads it from the redrive policy. The `retry` and `keep` outcomes end only when the queue gives the message up. For a queue that reports no such limit, `Run` therefore logs a warning, and then starts.

A driver that could not read the limit says why in `QueueLimits.MaxReceivesUnknown`, and `Run` logs a different warning with that reason. `sqsqueue.Resolve` does this when SQS denies `GetQueueAttributes`. The worker runs without the limit, so a role that lacks this one action does not stop the worker from starting. `Run` writes the warning, not `Resolve`, because only a process that receives loses anything, and because `Resolve` has no logger. `Run` rejects limits that give both a limit and a reason why it is unknown.

The registry keeps what the user registered, as it was given. The checks are split by what they need:

- Registration returns only the errors that need neither the options nor the drivers. One registry can therefore be checked early and run under different options, and `Registry.Spec` reads back what was registered
- `New` takes the options from `Deps.Options`. It checks the options and the shape of `Deps.Queues` without I/O
- `Run` and `Once` open the queues, fill the zero fields of every kind from the options, and check every kind against the options and the drivers

The same `Options` value also goes to `dynamostore.New`. Only a zero field takes a default. A negative value is rejected and is not treated as unset.

The user's message type `M` is a type parameter everywhere a message appears. The library reads only `M.JobRef()`, which gives the partition, the job ID and the kind. Everything else about a message goes through codecs:

- `Codec` reads and writes queue bodies, and gives a job its context and its span attributes
- `RunCodec` builds the messages that the library starts itself (scheduled units, triggers and reruns) and derives their job IDs. Each job ID is a pure function of the arguments of the method that builds the message. `RunCodec` is a separate interface, so that a service that has only jobs and events does not implement it. `Run` refuses a registry that has periods when there is no `RunCodec`
- `ItemCodec` turns a message into string metadata and a byte payload for the store, and back

## Detailed design

### Configuration

`Deps.Queues` lists the queues that a loop reads. Each `QueueConfig` names a queue, gives its concurrency, and lists the registries, or the parts of registries, that handle its messages. The configuration is a Go value and has no file format. It names queues and does not hold drivers.

`New` opens nothing, so a process that only calls `Trigger` or `Rerun` opens no queue that it does not send to. `Run` and `Once` open every queue before they build any lane. A lane is one configured queue as the loop reads it. Each queue is opened through `Deps.OpenQueue`, within `Options.CallTimeout`. `Run` and `Once` open the queues through the same opener as the default dispatcher, and that opener keeps every queue that it opened. A queue that `Trigger` opened, or that was opened in a start that then failed, is therefore not opened again.

If any queue cannot be opened, `Run` or `Once` refuses to start. It names all of those queues in one single-line error that wraps each cause, so one deploy shows every missing queue. A missing queue is found in this way only when the opener checks that the queue exists. `sqsqueue.Resolve` checks this. `sqsqueue.New` with a URL does not.

Concurrency is set per queue. Nothing is shared across queues, and no queue is read before another. A concurrency of zero means 1, just as a zero `Options` field takes a default. A negative concurrency is rejected.

The registries are listed per queue, so the configuration says which queue handles a kind. A job kind or a schedule is on one queue only, and the configuration check rejects one that is on two queues. The jobs that the library sends itself (scheduled units, triggers and reruns) then have one destination, and nothing has to be guessed. `New` also rejects a job kind that is the trigger kind of a schedule, whether that job kind is on the schedule's own queue or on another. `New` can check this because it knows `TriggerPrefix`.

`New` copies `Deps.Queues` and computes the routes. `Run` computes the routes again. It refuses to start if a job kind or a schedule was registered since `New`, because `Trigger` and `Rerun` would not find it. A registry with only event subscriptions may still serve several queues.

A queue may also take only a part of a registry, through `QueueConfig.Parts`. Each `Part` names a registry, the job kinds and the schedules that the queue takes from that registry, and whether the queue takes the registry's event subscriptions. A service with one registry can then put a long job kind on a queue of its own, or put its events on a different queue from its jobs. The service does not have to split its registrations into several registries, and the routing stays in `Deps.Queues`.

These rules apply to parts:

- The one-queue rule still holds for each job kind and each schedule, so `Trigger`, `Rerun` and the default dispatcher follow the parts
- Every job kind and every schedule of a registry that is listed in `Parts` must be taken by some queue. The configuration check rejects one that no queue takes. Without this check, `Trigger` and `Rerun` would find no route for it, and only when they are called
- Event subscriptions may stay on no queue, for a service that handles them elsewhere through `Registry.HandleEvent`. They may also be taken on several queues, as the subscriptions of a registry that has only events may be
- A part must take something
- A part may name only job kinds and schedules that its registry has, so that a typo is not read as a kind on no queue
- A registry is listed at most once per queue, whole or as a part

A scheduler process whose registry has only periods can therefore list parts that name schedules only. A part that names a job kind needs that kind to be registered in the same process too.

The registries of one queue must not share a job kind or a schedule, because either registry could take the message. They may share an event key, and they may have event key prefixes that overlap (issue 23). Each registry looks the key up on its own, and uses an exact subscription before a prefix subscription. The loop calls every subscriber that was found, in the order of the queue's `Registries` and then its `Parts`. When one subscriber fails, the loop still calls the rest, so that the failure of one registry does not keep the event from the others.

The loop keeps no record of which subscriber succeeded. A failure therefore redelivers the message to all of the subscribers, and each subscriber must be idempotent, as at-least-once delivery already requires. The first failure in that order settles the message. When no subscriber fails, the longest `requeueAfter` sends the message again, once. Spans and metrics do not name the subscriber. A failure after the first one is logged. The subscribers of one key run one after another within one receive, so the visibility timeout must cover all of them together.

`Run` merges the job kinds of a queue's registries and checks them against the limits of that queue. Spans and metrics keep one `Options.Prefix` for every queue.

`Run` starts one worker per slot, which means as many workers on a queue as the queue's concurrency. Each worker receives one message and handles it to the end before it receives again. Three things follow:

- A queue never has more messages in handling than its concurrency
- A queue whose workers hold long jobs does not keep the other queues from receiving
- No received message waits behind another message while its visibility runs out

The stop signal reaches every running job, and `Run` returns after the last handler returns. `Once` handles one message. It refuses a loop with several queues, because it would otherwise have to pick one of them.

Task protection is shared by the workers, because the protector protects the whole process. Each running job with a `Spec.Protect` holds a deadline, which is the job's start plus `Spec.Protect`. The process is protected up to the latest deadline among the running jobs. When a job starts, and on a heartbeat, the loop calls the protector only if that deadline is later than the current protection. A job that starts later therefore extends the protection, and a job that ends sooner does not shorten it. The protection is removed once, when the last job that holds a deadline ends. A call that failed may still have taken effect. After a failed `Protect`, the loop therefore removes the protection too, but it tries this only once. After a failed `Unprotect`, the next job sets the protection again. Each call to the protector gets a deadline of `CallTimeout`, for two reasons: the handler's context has no deadline, and the calls are made under the lock that the workers share.

### Dispatching

The library starts some jobs itself: the units of long scheduled tasks, and the jobs of `Loop.Trigger` and `Loop.Rerun`. The loop sends these jobs through `Deps.Dispatch`, which is a `func(ctx, m M) error`. Each call is made within `CallTimeout`. `Dispatch` takes the message and not a body, so an outbox can store the job in its own form.

When `Deps.Dispatch` is nil, the loop uses its default dispatcher, which `New` builds. The default dispatcher works as follows:

- It encodes the job with `Codec`
- It maps every job kind, and the trigger kind of every schedule, to its queue. It refuses a kind that no queue handles
- It opens a queue on the first job for that queue, and keeps the queue. A `Trigger` or a `Rerun` that is refused by its checks therefore opens no queue. `Run` opens its queues through the dispatcher's opener, so those queues are not opened again
- It opens a queue outside the dispatcher's lock. A slow open holds up only the jobs for that queue, each until its own context ends. A failed open is tried again on the next job

With the default dispatcher, `New` rejects a long scheduled task whose unit kind is not a job kind of some queue. A caller's own `Dispatch` is not held to that check, because an outbox may route a kind elsewhere. To find out whether a failed job is rerunnable, `Rerun` looks the job's kind up in the registries of `Deps.Queues`.

### Receiving

Each worker receives one message, decodes it, and ends it in one of four ways:

| Outcome | Queue call | When |
| --- | --- | --- |
| `ack` | Delete | The work is done, the item is terminal, or the body is invalid |
| `requeue` | Send, then Delete | A subscriber asks to be called again later, or another worker holds the job's lease |
| `retry` | ChangeVisibility | A failure that waiting can fix |
| `keep` | None | An unreadable body, or a job kind or an event key without a handler |

- For a `requeue` behind another worker's lease, the delay is the rest of that lease, and at least a second. The delay of a `requeue` is capped at the queue's maximum delay
- For a `retry`, the visibility doubles from `RedeliveryBase` with each receive, up to `RedeliveryMax`. It is jittered by 10% and never goes above that cap
- For a `keep`, only a code fix helps. The dead-letter queue takes the message at the maximum receive count

`Decode` returns a job, an event or a drop. An error that wraps `ErrUnreadable` keeps the message. An error that wraps `ErrInvalid` makes the loop count the message in `<prefix>.worker.discarded` and delete it. A drop lets the codec delete messages that it recognizes but has no use for.

A decoded job must have an ID without `#`, and a kind. The loop treats a job without them as `ErrInvalid`, because the ID is a part of the item key and the kind picks the handler. The stores apply the same key rule on `Take` and `Cancel`, and they also require a partition. `Requeue` sends before it deletes, so a crash between the two calls duplicates the message instead of losing it.

### Jobs

`Store.Take` creates the item as `running`, with attempt 1 and a lease. If the item already exists, the loop reads it and acts on what it finds:

- A terminal item: the loop deletes the message
- A live lease: another worker is running the job, and the loop sends the message again after the rest of the lease
- An expired lease: the loop takes the job over with `Retake`

`Retake` is conditional on the attempt and the failure count that the loop read, so two workers that see the same expired lease cannot both take the job. A takeover counts as a failure when the earlier attempt was neither released nor failed, because in that case the worker was killed or the handler stopped between steps. At `MaxErrors` the job fails, and the failure reason says that the lease ran out.

While the handler runs, the loop reads the item every `Heartbeat`, keeps the message invisible for the rest of the lease, and reports the job as overdue past `Timeout`. `New` rejects a `Heartbeat` that is not shorter than `Options.Lease`. With such a heartbeat, the visibility that is set from the lease would run out before the first heartbeat, and the message would come back while its job still holds the lease.

The handler extends the lease through `Task.Checkpoint` or `Task.Step`. Both also return `canceling` when someone has asked to cancel the job. Writes are conditional on the attempt in `Claim`, and the task does not read the attempt again. After a takeover, the old handler's writes therefore fail with `ErrConflict` and do not overwrite the new attempt.

A handler ends the job with `Finalize` and then `Finish`. `Finalize` moves the item to `finalizing`. After that, a cancel request no longer applies. `Finish` accepts only a finalizing item. A finalizing item whose lease runs out goes back to `running` when it is taken over.

A client that loses the answer to a write sends the write again, and the second write then finds the item already changed. When `Finalize`, `Finish` or `MarkCanceled` of `Task` gets `ErrConflict`, the task reads the item. If the item is in the state that this attempt was writing, the write counts as done. The stores do the same for `Fail`: one attempt counts one failure, and a second `Fail` returns the item as the first one left it.

A lost answer to `Take` or `Retake` is harder to recognize, because another worker can write the same values. `dynamostore` therefore writes `take_token`, 16 random bytes that are new for each take. When the condition of a take fails, DynamoDB returns the item. If the item holds the token of this take and the attempt that this take writes, the take counts as done. This needs no extra read. The attempt is compared too, because a worker of an earlier release takes a job over without changing the token. When such a takeover fails the job, it keeps the attempt as well, so `Take` does not accept an item that has ended. The attribute is binary, because `decode` passes unknown string attributes to `ItemCodec.Restore`, and workers of an earlier release would do that with the token.

A handler that returns nil without a terminal item leaves the message to redelivery. When a handler returns an error, the loop counts a failure and requeues the message after the kind's backoff. A `Permanent` error fails the job at once. On the stop signal, `Step` and `Parallel` return `ErrReleased`. The loop then writes `Release`, and the next worker takes the job without counting a failure. The stop signal does not cancel the calls that take a job, because a canceled take may have been written. A job that was taken after the signal is released without starting its handler.

`Spec.Protect` asks the `Protector` to keep the process from scale-in for that long while the job runs. `Spec.Protect` must be at least the kind's timeout, so that the protection does not end while the job is expected to run. `Run` checks every kind, including the trigger kinds, against `Protector.Limits`. The bounds belong to the driver (ECS allows 1 minute to 48 hours). Without a protector nothing is checked.

### Events

The registry routes an event by its key. It uses exact subscriptions first, and then prefix subscriptions. Overlapping prefixes are rejected at registration, so a key matches at most one prefix, and routing does not depend on the order of registration.

A subscriber returns a wait, `requeueAfter`. When the wait is positive, the loop sends the message again after that wait. This keeps the worker free, because the worker does not sleep. Like a job handler, a subscriber gets a context that the stop signal does not cancel, so the subscriber finishes the message that it has before `Run` returns. The loop does not extend the visibility for a subscriber. The queue's visibility timeout must be longer than the longest subscriber.

`Registry.HandleEvent` is the same routing for a caller that receives the messages itself. `HandleEvent` has no service, no prefix and no providers, so it emits nothing. It returns what the loop would act on:

- nil for a handled event or a drop
- An error that wraps `ErrInvalid` for a body that the loop would count and delete
- An error for everything that the loop would leave to redelivery

A `requeueAfter` and a missing subscriber are plain errors there. Telling them apart would need exported names, and those wait for a caller that needs them. A missing subscriber cannot be a compile-time error, because subscriptions are keyed by strings at run time and the sender picks the key. `Registry.Subscribed` lets a caller check every key that it expects, at start or in a test, as `Registry.Spec` does for job kinds.

### Idempotency keys

Several registries of one queue may subscribe to one key, and one failure redelivers the message to all of them. Each subscriber therefore has to recognize an event that it has already handled. The library does not record this. It derives the key that a subscriber records, for any message format.

`Identified` is an interface with two methods, `EventSource` and `EventID`. An event value implements it to say which event it is. `EventKey(value, subscriber)` takes the value that a subscriber was given and a name that the caller gives. It returns the key, whether the value is `Identified`, and an error.

Both are in `internal/job` and are forwarded by `pkg/gobworker`. They are not in a format package, for two reasons: many applications have a message format of their own, and recognizing a redelivered event does not depend on the format. The core packages still read no body. The user's `Codec` builds the value, and the interface asks the value for two strings. The methods are not named `Source` and `ID`, so that a struct with fields of those names, such as `cloudevent.Event`, can have the methods. `EventKey` takes the value as `any`, which is how a subscriber receives it, so a subscriber calls `EventKey` without a type assertion.

A value that is not `Identified` gives `ok` false and no error. The library cannot tell which event the value is, so the application derives its own key or runs without one. An empty source, ID or subscriber name is an error, because an empty part would give several events or several subscribers one key.

The source and the ID together identify the event. CloudEvents works in the same way: a producer keeps `source` and `id` unique for each event, and a consumer may treat events with equal values as one event. The name tells the subscribers of that event apart. The name is an argument and not a field of `Registry`, because the loop has no use for it, and because the subscribers of one registry may need different names. A publisher that wants an event to be handled once more sends it with a new ID.

`EventKey` builds the key from exactly these three parts. A subscriber that deduplicates by something else, such as an order number, replaces a part. It passes a value of its own type whose `EventID` returns the number.

The key is the SHA-256, in lowercase hexadecimal, of the source, the ID and the name, each preceded by its length in bytes as a 64-bit big-endian integer. The parts may contain any character, so no separator is safe. The length before each part makes the hashed bytes unambiguous. The hash gives 64 characters, which fit any store's key and contain nothing that a caller's key scheme uses as a separator. Stored keys depend on the output, so tests fix it with literal values.

The library derives the key and does nothing more with it. The application stores the key in its own database, in the same transaction as the subscriber's writes.

### CloudEvents

`cloudevent` is an optional package. It holds one format that a publisher and its subscribers can agree on, and it is separate from the loop. `internal/cloudevent` imports only `internal/job` and the standard library, and `pkg/cloudevent` forwards it. The core packages, `pkg/gobworker` and the drivers still know no message format. A service that has its own format does not import the package. The package name is a singular noun, so that `cloudevent.Event`, `cloudevent.Encode` and `cloudevent.Decode` read without repeating it. `Event` implements `Identified` with its `source` and `id`.

`Encode` writes an `Event` as a queue body in the JSON event format of CloudEvents 1.0.2. It does this by hand with `encoding/json` and adds no module dependency, because `Encode` writes only six members. `Encode` works as follows:

- The members come in a fixed order: `specversion`, `id`, `source`, `type`, and then `datacontenttype` and `data` when they are set
- `specversion` is `1.0`, because the attribute holds the major and the minor version only
- `data` is a JSON value that is stored directly, not a string that holds JSON. Section 3.1.1 of the format requires this for JSON content
- In the format, a missing `datacontenttype` means `application/json`. `Encode` therefore writes `datacontenttype` only when the caller sets it, and an encoded event decodes to the same `Event`
- Under a content type that is not JSON, the format wants the content as a JSON string. `Encode` therefore rejects any other data under such a content type
- `Encode` rejects an empty `id`, `source` or `type`. It also rejects a control character or a noncharacter in one of them, because the CloudEvents string type excludes these

The caller chooses the `id`, because only the caller knows whether a send repeats an event. A repeated event must carry the same `id`, and the specification makes `source` and `id` together unique for each event. The library has no function that publishes. The caller sends the body.

The event travels in structured mode, which means that the whole event is in the message body. CloudEvents 1.0.2 defines protocol bindings for AMQP, HTTP, Kafka, MQTT, NATS and WebSockets, and none for SQS. No rule therefore maps attributes to SQS message attributes, and `sqsqueue` reads no message attributes. Structured mode needs no change to `Queue`, `Received` or the drivers. The media type `application/cloudevents+json` has no place on an SQS message and is not carried.

`Decode` reads such a body for the user's `Codec.Decode` and returns the envelope. The envelope is an event with the `id` as `ID`, the `type` as both `Type` and `Key`, and the `Event` as `Value`.

- The key is only the type, because the specification names routing as a use of the type, and exact and prefix subscriptions fit reverse-DNS type names. A caller that routes by the source sets `Key` itself
- The value is the whole event and not its data, because the event is the `Identified` value that a subscriber passes to `EventKey`
- `Decode` reads the members through a map, so that `ID` is not taken for `id`
- `Decode` treats a null as unset, as the format says
- With either of the errors below, the envelope keeps the `ID` and the `Type` that were read, for the logs

The `specversion` decides which error a wrong body gets.

A body that is not a JSON object, or whose `specversion` is unset, not a string or not `1.0`, gets an error that wraps `ErrUnreadable`. Nothing says that such a body is a CloudEvent of this version. It may be a job body that was passed to `Decode` by mistake, the notification that Amazon SNS wraps an event in, or an event of another version. The loop deletes an invalid message. With `ErrInvalid` here, one mistake in routing or in a subscription would therefore lose every event. Because the messages are kept, they end in the dead-letter queue, and a fix to the code or to the configuration can still handle them.

A body with `specversion` `1.0` is a CloudEvent. It gets an error that wraps `ErrInvalid` when its `id`, `source` or `type` is unset, empty or not a string, or when it has both `data` and `data_base64`, which the format excludes.

Binary data on its own (`data_base64`) gets an error that wraps `ErrUnreadable`. Such a body can be a valid event that this package does not read, and a subscriber that was handed the event without its data would lose the data.

### Scheduled tasks

A `Period` names a scheduled task and gives its period. The period divides a day into whole minutes. `Loop.Trigger` reads the periods from the registries, which got them from `NewRegistry`. The scheduler process therefore builds the same loop, and may give it registries that have only periods. The scheduler calls `Trigger` with the schedule name and, optionally, a scheduled time and an attempt.

`Trigger` sends the job that `RunCodec.Trigger(service, kind, schedule, at, attempt, scheduledAt)` builds. The job's ID is derived from those arguments, so a second trigger for the same period finds the item and is dropped. `Trigger` refuses a time in the future and a time older than `Retention`. It also refuses a terminal run, unless `--attempt` asks for a retry within `RetryWindow`. `Trigger` checks the arguments before it reads the store, and the job goes to the dispatcher only after every check has passed, so a wrong command touches no queue. `Rerun` works in the same way: it checks the key, reads the store for the status and the kind, and dispatches last.

A short task is registered with `AddScheduledFunc` and runs inside the trigger job. It writes no checkpoint, so its lease is not extended. The trigger job takes the lease that was given to `AddScheduledFunc`, or `Options.Lease` when that lease is zero, and the run must end within it. After that lease, another worker that receives the message takes the same period over and runs it alongside the first run. The heartbeat keeps the message hidden for the rest of the lease, as it does for any job.

A long task is registered with `AddScheduledJobs`. It lists the units for the period and sends one job per unit. `RunCodec.Scheduled` builds each job, with an ID that is derived from the schedule, the scheduled time and the unit key. Each unit is therefore retried and reported on its own.

A failed run is tried again with the backoff only when its period is a day. A run of a shorter period fails at once and leaves the work to the next run, and `Trigger` refuses `--attempt` for it. This also holds for a long task that could not send one of its units: the units that were sent run, and the library does not send the missing one for that period.

### Stored item

`dynamostore` keeps one item per job, at `pk = <partition>#JOB#<job ID>` and `sk = JOB`. The library's attributes have fixed names. The meta that `ItemCodec.Fields` returns adds string attributes, and it is rejected if one of its keys collides with a library attribute. Times use `2006-01-02T15:04:05.000000Z07:00` in `Options.Location`. This layout sorts as a string when the offset is fixed. Terminal writes set `expires_at` to the end time plus `Retention`, for DynamoDB TTL.

Three writes fail a job: a permanent failure, a failure at the limit, and a takeover at the limit. Each of them also copies `service` into `failed_in`. A global secondary index on `failed_in` and `finished_at` then holds only failed items, and `Failed` queries the index for one service, newest first. The index trails the table and projects keys only. `Failed` therefore reads each job back with a consistent read, and leaves out a job that is gone or is no longer failed.

`Failed` is a method of the store drivers, as `Cancel` is, and not a method of `Store`. The loop does not call it, and a caller's own store does not need to have it. `storetest` fixes its behavior for `memstore` and `dynamostore`.

### Telemetry

Names start with `Options.Prefix`. `<prefix>.worker.queue` and the `queue` log key carry the configured queue name. `<prefix>.job.lease_expired` and `<prefix>.job.overdue` are booleans that are set to `true`. `<prefix>.job.status` is the terminal status. `<prefix>.worker.outcome` is one of the four outcomes. `<prefix>.worker.receive_count` is an integer. Log filters and alarms read these values, so tests fix them.

Each received message is one `worker.handle` span and one record of `<prefix>.worker.handle.duration`, timed with `Deps.Now`. `<prefix>.worker.error` and `<prefix>.worker.requeue_reason` take their values from closed lists. `<prefix>.worker.last_receive` is set when a `retry` or a `keep` ends the last receive that `QueueLimits.MaxReceives` allows.

Failures have no counter. They are counted from the histograms by attribute, so a rate and its total come from one metric. A job that never returns records no histogram. Two cases therefore have counters: a takeover that counts a failure has `<prefix>.worker.lease_expired`, and a take that runs past its timeout has `<prefix>.worker.overdue`.

`<prefix>.job.status` and `<prefix>.job.duration` come from the receive that ended the job, and only when the attempt is that receive's own. A handler whose job was taken over finds that the newer attempt ended the item, and reports neither. A takeover at the failure limit keeps the attempt, so a handler that finds its item `failed` reports neither as well. A worker that ends a canceling job after its lease also keeps the attempt. A `canceled` item that finished after its lease therefore counts as that worker's, and the handler reports neither. The same holds in the rare case that the handler itself marks the job as canceled after its lease ran out.

`Options.Semconv` adds the OpenTelemetry messaging conventions to the handle span, and adds two of their metrics. The queue driver supplies `messaging.system.name` through `QueueLimits.System`, so the core packages name no messaging system. `Run` rejects `Semconv` on a queue that reports no system. [operability.md](operability.md) explains how an operator reads these signals and what to alarm on.

## Alternatives considered

- A message type defined by the library, with the application's fields in a map. Rejected because handlers would have to parse their own payload out of an untyped value on every call, and the application's existing message format would have to change. A type parameter keeps the application's type and its fields.
- Using only the queue's visibility as the lease, without a store. Rejected because others cannot read the visibility, the visibility ends with the message, and it has an upper bound (12 hours on SQS). A long job could then not be observed, canceled or taken over safely.
- One driver interface that covers both the queue and the store. Rejected because the queue and the store fail independently and are replaced independently. The in-memory drivers also test them separately.
- Replacing the library's own telemetry names with the OpenTelemetry messaging conventions. Rejected because those conventions are in development and renamed `messaging.system` between two releases, so they cannot be the contract that dashboards rely on. `Options.Semconv` adds them beside the library's names, written out at one release. Only the handle span is renamed, because a span can have only one name.
- Reading `OTEL_SEMCONV_STABILITY_OPT_IN`. Rejected because that variable is for instrumentations that emitted the conventions of v1.24.0 or earlier.
- `TransactWriteItems` with a client request token, to make a take safe to send twice. Rejected because a transaction uses twice the write capacity, and because it adds a method to `dynamostore.API`, which breaks callers that implement it.
- Recognizing a take by its lease and its attempt, without a token. Rejected because two workers can write the same lease. Both would then run the job.
- Listing failed jobs with a Scan. Rejected because a Scan reads the whole table for a handful of items.
- A second item per failed job, written in a transaction, to serve as the list. Rejected because it doubles the write and adds a transactional call to the driver's API, for something that an index does.
- Indexing running items too, in order to list them. Rejected for now because it adds one index write when a job is taken and another when the job ends, for every job, and no caller needs the list.
- Hard-coding the SQS limits in the loop. Rejected so that the core packages have no AWS knowledge. `Queue.Limits` and `Protector.Limits` let each driver state its bounds, and `Run` checks every job kind against them.
- Options given to `NewRegistry`. Rejected because the loop's settings, such as `Heartbeat`, are known only when the loop is built, and two sources of options could disagree.
- Publishing the backoff and redelivery calculations and the trigger handler. Rejected because `Loop.Once` shows their effects on the queue, and those effects are what callers rely on. The formulas stay free to change.
- Fixed loop timings (receive wait, retry wait, redelivery cap, call timeout). Rejected because queues other than SQS, and tests, need other values. The values that the queue bounds are checked against its `QueueLimits`.
- Passing over every failure of `GetQueueAttributes` in `Resolve`. Rejected because a throttle or a timeout may not happen at the next start. The same worker would then set `last_receive` after one start and not after another, and nothing but a start-up log line would show the difference. A denial is the same at every start.
- A logger argument on `Resolve`, or the default logger of `log/slog`, for the warning of a denied `GetQueueAttributes`. Rejected because a process that only sends would log a warning about something that it does not use, and because the loop already has the caller's logger.
- Extending the lease of a short scheduled task on each heartbeat while the task runs. Rejected because a task that hangs would then hold its period forever. A lease that is set per task keeps the bound explicit, as checkpoints do for jobs.
- Canceling a subscriber's context on the stop signal. Rejected because the message then used up a receive and ran again, while a job handler finishes its step on the same signal.
- Opening the queues in `New`. Rejected because `Trigger` and `Rerun` are methods of the loop. A command process would then open every queue, and a wrong command would touch the queues before its checks. The default dispatcher opens a queue only on the first job for the same reason.
- For a kind on several queues, sending to the first queue in the order of `Deps.Queues`, or a field that names the destination. Both were rejected, and such a configuration is refused instead. The first is an order that nobody reads as a rule, and the second adds a setting for a case that no user has.
- A dispatcher that is given a queue name and an encoded body. Rejected because an outbox needs the job itself, to store it in its own way. A dispatcher that sends bytes can still encode the job with the `Codec`.
- One list of registries shared by every queue in `Deps.Queues`. Rejected because every queue would then handle every kind. Listing the registries per queue keeps a kind on the queues that are meant for it.
- Queue drivers in `Deps.Queues` instead of names. Rejected because the queues would then be opened before the loop can check them, and a missing queue could not be reported by its configured name.
- A registry view, `Registry.Select(...)`, listed in `Registries` instead of `Parts`. Rejected because the view would be a `*Registry`, and its alias would expose `AddJob`, `Subscribe` and `HandleEvent` on something that is only a selection. `Part` is data and adds no method.
- Leaving a job kind of a parted registry on no queue, and keeping its messages like those of a kind that no registry has. Rejected because the mistake would show only when `Trigger` or `Rerun` is called, or when the dead-letter queue fills. The configuration check can name the mistake at `New`.
- Selecting events per key or per prefix in a part. Not done because the two cases in issue 21 only need events to be separate from jobs, and because it would redefine the exact-before-prefix lookup and the overlap check per queue. A part takes all of its registry's subscriptions or none of them.
- Checking registrations across registries as they are made. Rejected because a registry does not know which queues it will serve. `New` and `Run` check the registries of each queue together.
- Recording in the library which events a subscriber has handled, with a store interface, DynamoDB attributes and a TTL. Rejected for two reasons. First, a record needs a stable identity for each subscriber, and a registry has no such identity: its place in `Registries` changes when the configuration changes. Second, a record that is written separately from the subscriber's side effect is wrong when the process dies between the two writes. If the record is written after the side effect, the event is handled twice. If it is written before, the event is lost. Only the application can put both in one transaction, in its own database.
- A name on `Registry` for the key. Rejected because the loop would not read it, and the caller can pass a name at the place where the key is made.
- CloudEvents in binary mode, with the attributes as SQS message attributes. Rejected because the specification has no binding for SQS to follow, and because `Received` and both queue drivers would have to carry message attributes that the loop does not use.
- A module dependency for the CloudEvents format. Rejected because the package writes six members and reads seven, which `encoding/json` does, and the module's dependencies stay as they are.
- Unwrapping an Amazon SNS notification in `Decode`, or in a function beside it. Rejected for three reasons: `Decode` would have to guess the wrapper from the shape of the body, the wrapper is AWS knowledge in a package that has no AWS knowledge, and raw message delivery on the subscription removes the wrapper. A caller that keeps the wrapper takes its `Message` member out with one `json.Unmarshal`.
- A key that joins `source`, `id` and the name with a separator, or with escaping. Rejected because the parts may contain any separator, and because an escaped key varies in length and can hold the characters that a caller's own key scheme splits on. The hash is not readable. A caller that wants to read keys stores the source and the ID beside the key.
- `ErrInvalid` for a JSON object without `specversion`, as for the other required attributes. Rejected because the loop deletes an invalid message, and a body without `specversion` was never a CloudEvent. It is a job body or an SNS notification, for example, and not a broken event. Such a body is kept as unreadable.
- The event type as a part of the key. Rejected because the source and the ID identify an event, as in CloudEvents.
- The key function in `cloudevent`, taking the source, the ID and the name. Rejected because many applications do not use CloudEvents, and the key would then serve only the applications that do. An interface in the core serves any event value, and `cloudevent.Event` is one implementation of that interface.

## Risks and open questions

- The API may change before v1, in particular the split between `Codec`, `RunCodec` and `ItemCodec` and the fields of `Options`.
- The DynamoDB and SQS drivers have been run only against an emulator (LocalStack 4.4.0), not against AWS. The `dynamostore` wire tests fix the requests that `Take` and `Get` send. `sqsqueue` has no wire tests.
- SQS hides a message for at most 12 hours from its first receive. A job that runs longer keeps its item lease. Other workers, however, receive its message and send it again every few minutes, and the loop logs a warning on every heartbeat.
- Event subscriptions that are added after `Run` opens the queues are not checked across the registries of a queue. They must not be added while `Run` reads them.
- It is not decided whether to export the routes (job kind to queue) that `New` computes, for callers that write jobs through their own outbox and need the destination that the loop uses (2026-12-05, issue 21). The decision needs a caller with an outbox for which `Deps.Dispatch` is not enough. It also needs a choice between a function of `Deps.Queues` and `Options`, and a method of `Loop`.
- A body without `specversion` that reaches `cloudevent.Decode` is kept. One example is the notification that Amazon SNS wraps a message in when raw message delivery is off. Such a message uses up the queue's receives and ends in the dead-letter queue. On a queue without a redrive policy, it is received until its retention ends. The shape of the wrapper was read from the AWS documentation, and no test ran against SNS.
- `EventKey` has no fourth part, such as a tenant in addition to the source. A caller that needs one joins it into the source or the ID, and has to keep that join unambiguous itself. The length prefixes do this only for the three parts. A list of further parts is not decided until a caller needs one. Adding such a list must leave the key of a call without further parts unchanged.
- `cloudevent.Encode` does not check that `source` is a URI-reference, or that the body fits the queue's message size.
- `cloudevent.Event` has no `subject`, `time`, `dataschema` or extension attributes. Fields can be added to it without breaking callers. This is not decided until a caller needs one.
- When the client gets no answer to any of its sends of a `Take` or a `Retake`, or `CallTimeout` ends the call first, the take may have been written although the call failed. The item is then `running` with no worker on it. The job waits for the lease, and the next takeover counts a failure. With `MaxErrors` 1, the job then fails although its handler never ran. Reading the item again after the error would narrow this gap. It is not done, because DynamoDB is likely to be failing at that moment.
- A failed `Protect` is logged and tried again at the next heartbeat, and the job runs unprotected in between. A failed `Unprotect` is tried again before the next receive, unless every `Protect` since the last removal failed too. In that case the process can stay protected until the time that such a `Protect` asked for.
- `sqsqueue.Resolve` takes the error codes `AccessDenied` and `AccessDeniedException` as a denial. The SQS documentation names both. No test ran against SQS with a role that lacks `sqs:GetQueueAttributes`.

## Verification

- Unit tests on `internal/worker` run the loop on `memqueue` and `memstore` with a fake clock, and use `testing/synctest` for the heartbeat. They follow the common uses: a job that runs to the end, retries and the failure limit, a duplicate delivery, the heartbeat, stopping and protection, events, scheduled tasks and reruns. The groups of tests below add to these:
  - Configuration tests build a loop from three queues, each with its own concurrency, through a recording `OpenQueue`. They check every rejection of the configuration check by its literal error
  - Other tests show that `Run` tries every queue, names every queue that it cannot open together with each cause, opens all of the queues before it checks the limits of any queue, and gives each `OpenQueue` call its own `CallTimeout`
  - An `sqsqueue` unit test shows that `Resolve` fails on a missing queue
  - `sqsqueue` unit tests show that `Resolve` returns a queue with an unknown receive limit when `GetQueueAttributes` is denied, and that it fails on any other error of that call. A `Run` test fixes the warning for such a queue by its literal text
  - `Run` tests with three in-memory queues under `testing/synctest` show that a queue holds at most its concurrency in handling, that a full queue does not keep the other queues from receiving, and that stopping releases every running job
  - Dispatch tests on two in-memory queues show the following:
    - The units of a long scheduled task and a rerun reach the queue of their kind
    - A trigger job reaches the queue of its schedule
    - `Deps.Dispatch` receives the units instead of a queue
    - The default dispatcher opens a queue once, on its first job
    - A `Trigger` or a `Rerun` that is refused by its checks opens no queue
  - Part tests split one registry over two queues, as in issue 21. They show the following:
    - The default dispatcher, `Trigger` and `Rerun` send each kind and each trigger to the queue whose part names it
    - `Run` handles a job or an event only on the queue that takes it, and keeps the others
    - A long scheduled task in one part sends its units to the queue of the other part
    - A registry that has only periods routes `Trigger` through a part
    - A job kind that is added after `New` to a parted registry stops `Run`
    - `New` copies the names of a part
    - Every rejection of a part is checked by its literal error
  - Tests with two registries of one queue that subscribe to the same key, as in issue 23, show the following:
    - Both subscribers are called in order, also after the first one fails
    - The message is deleted only after both return nil
    - One failure extends the visibility and calls both again on redelivery
    - The first failure settles the message
    - The longest `requeueAfter` is used
    - A second failure is logged
  - A protection test with overlapping jobs shows that the protection is held until the last job ends and is removed once
- `internal/storetest` is one conformance suite. It runs against `memstore` and, when `GOBWORKER_AWS_ENDPOINT` is set, against `dynamostore` on a fresh table. `internal/queuetest` is the same kind of suite for queues, and runs against `memqueue` and `sqsqueue`. It covers receive counts, showing a message again, deleting, requeueing, and giving a message up at the receive limit. The `dynamostore` and `sqsqueue` integration tests run only on a local emulator, not in CI.
- `EventKey` tests in `internal/job` fix the key with literal values, which were computed separately from the code with `shasum`. They show that the key differs when the source, the ID or the name differs, or when bytes move from one part to the next. They also show that an empty part is an error, and that a value that is not `Identified` gives no key and no error. A test under `pkg/gobworker` derives the key of an application's own event type.
- `cloudevent` tests fix, with literal values, the body that `Encode` writes. A test under `pkg/cloudevent` runs an encoded event through `Registry.HandleEvent` to a subscriber that derives its key with `EventKey`. The other tests show the following:
  - An encoded event decodes to the same event
  - These bodies are `ErrUnreadable`: a body that is not a JSON object, a body without a `specversion` string (an SNS notification is one of them), a body with another `specversion`, and binary data
  - With `specversion` `1.0`, each of `id`, `source` and `type` is `ErrInvalid` when it is absent, null, empty or not a string
  - `EventKey` takes an `Event`
- Wire tests fix, with literal values, the DynamoDB keys, attribute names, time strings and expressions that `Take` and `Get` send. Observe tests fix the span names, the metric names, the attribute names and their values.
- `go vet`, `go test`, `go test -race -short` and `golangci-lint` run in CI. `.custom-gcl.yml` builds golangci-lint with three linters that it does not include: `declscope`, `featureenvy` and `namedshadow`.
