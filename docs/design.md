# Design

## Background and problem

A service that runs work in the background needs three things that a plain queue consumer does not give. A job can run for hours, longer than a message's visibility, and the process can be stopped by a deploy or by scale-in in the middle of it. A message is delivered at least once, so the same job request can arrive twice, and two workers must not run it at the same time. Someone also has to see whether a job is running, finished or failed, and how far it got, after the message is gone.

gobworker puts the state of each job in an item of a key-value store and uses the queue only to deliver requests. The item decides who runs the job; the message only wakes a worker up.

## Goals and scope

Goals:

- Run long jobs with a lease, progress checkpoints, cancellation, takeover after a crash, retries with backoff and a failure limit
- Run event subscribers and scheduled tasks from the same queue and process
- Keep the stored item and telemetry names stable, so that other programs and dashboards can read them
- Keep the library free of any one application's message format, tenancy or ID scheme

Out of scope:

- Ordering of messages
- Stores other than DynamoDB, and queues other than SQS, beyond the in-memory drivers
- Stopping a handler that runs past its timeout
- A forced stop: releasing a running job and returning once a stop deadline passes
- Listing items stuck without a message, and listing running jobs
- Continuing the sender's trace
- Uniqueness by arguments and period at send time
- Priorities, rate limits, batch completion and workflows
- Delays over the queue's maximum, and cron expressions for schedules
- A lease per long scheduled task (`AddScheduledJobs`); its trigger job takes `Options.Lease`

## Assumptions and constraints

- The Go, aws-sdk-go-v2 and OpenTelemetry versions in `go.mod`. CI also runs the latest stable Go
- The queue delivers at least once and may reorder. Handlers must be idempotent
- The store has conditional writes on one item and strongly consistent reads
- Lease times are compared as strings in the store, so `Options.Location` must have a fixed offset (no change between 1970 and 2100) and every writer must use the same one
- Other programs read the DynamoDB attributes, metric and attribute names and their values. These are fixed by tests with literal values and change only as a breaking change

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

`internal/worker` holds the loop, the registry and the interfaces. It imports no AWS module. Drivers live in `internal/dynamostore`, `internal/sqsqueue`, `internal/ecsprotect`, `internal/memqueue` and `internal/memstore`, and import only `internal/worker`, the standard library and external modules. Queue limits reach `internal/worker` through `Queue.Limits`, and protection limits through `Protector.Limits`, not through constants.

Callers import `pkg/gobworker` and one package per driver under `pkg/`. These hold only type aliases, constants, variables and one-line functions that call `internal/`, and export only what the one user, hakomichi, names, plus the types that appear in those declarations. An alias is the same type as the one it names, so the internal types keep unexported every method callers don't call (`validate`, `withDefaults`, `terminal`, `claim`); the drivers reach those through package functions of `internal/worker` that `pkg/` does not forward, such as `ValidateKey`, `ResolveOptions` and `ClaimOf`. Callback contracts are plain function types (`Spec.Handler`, the function given to `Subscribe`, `AddScheduledFunc` and `AddScheduledJobs`, `Deps.Dispatch`, `Deps.Now`), so they need no exported names.

The loop's own timings are `Options` fields too: `ReceiveWait`, `ReceiveRetry`, `RedeliveryMax` and `CallTimeout`. Those the queue bounds (`ReceiveWait`, `RedeliveryMax`) are checked by `Run` against `QueueLimits`, which the driver returns alongside its delay and visibility bounds. `QueueLimits.MaxReceives` is how often the queue lets a message be received before it gives it up; `sqsqueue` reads it from the redrive policy. The `retry` and `keep` outcomes end only there, so `Run` logs a warning for a queue that reports none, and starts.

The registry keeps what the user registered as given. `New` takes the options from `Deps.Options` and checks them and the shape of `Deps.Queues` without I/O. `Run` and `Once` open the queues, fill the zero fields of every kind from the options, and check every kind against the options and the drivers. Registration returns only the errors that need neither, so one registry can be checked early and run under different options, and `Registry.Spec` reads back what was registered. The same `Options` value also goes to `dynamostore.New`. Only zero takes a default; a negative value is rejected rather than treated as unset.

The user's message type `M` is a type parameter everywhere a message appears. The library reads only `M.JobRef()`: the partition, the job ID and the kind. Everything else about a message goes through codecs. `Codec` reads and writes queue bodies and gives a job its context and span attributes. `RunCodec` builds the messages the library starts itself (scheduled units, triggers, reruns) and derives their job IDs, each a pure function of its arguments; it is a separate interface so that a service with jobs and events alone does not implement it, and `Run` refuses a registry with periods but no `RunCodec`. `ItemCodec` turns a message into string metadata and a byte payload for the store and back.

## Detailed design

### Configuration

`Deps.Queues` lists the queues a loop reads. Each `QueueConfig` names a queue, gives its concurrency and lists the registries, or parts of registries, that handle its messages. The configuration is a Go value with no file format, and it names queues rather than holding drivers. `New` opens nothing, so a process that only calls `Trigger` or `Rerun` opens no queue it does not send to. `Run` and `Once` open every queue through the same opener as the default dispatcher, which keeps every queue it opened, so a queue opened by `Trigger` or by a failed start is not opened again, through `Deps.OpenQueue`, each within `Options.CallTimeout`, before it builds any lane. If any can't be opened, it refuses to start and names all of them in one single-line error that wraps each cause, so one deploy shows every missing queue. A missing queue is found this way only when the opener checks that the queue exists (`sqsqueue.Resolve` does; `sqsqueue.New` with a URL does not). Concurrency is per queue; nothing is shared across queues and no queue is read before another. Zero concurrency means 1, as zero `Options` fields take a default, and a negative one is rejected.

The registries are listed per queue, so the configuration says which queue handles a kind. A job kind or a schedule is on one queue only, and the configuration check rejects one on two queues: the jobs the library sends itself (scheduled units, triggers, reruns) then have one destination, with nothing to guess. A job kind that is the trigger kind of a schedule, on its own queue or on another, is rejected by `New`, which knows `TriggerPrefix`. `New` copies `Deps.Queues` and computes the routes; `Run` computes them again and refuses to start if a job kind or schedule was registered since, because `Trigger` and `Rerun` would not find it. A registry with only event subscriptions may still serve several queues. A queue may also take part of a registry through `QueueConfig.Parts`: each `Part` names a registry, the job kinds and schedules the queue takes from it, and whether it takes the registry's event subscriptions. A service with one registry can then put a long job kind on a queue of its own, or its events on a queue apart from its jobs, without splitting its registrations into several registries; the routing stays in `Deps.Queues`. The one-queue rule still holds per job kind and schedule, so `Trigger`, `Rerun` and the default dispatcher follow the parts. Every job kind and schedule of a registry listed in `Parts` must be taken by some queue, and the configuration check rejects one that is not, since `Trigger` and `Rerun` would otherwise find no route for it only when called. Event subscriptions may stay on no queue, for a service that handles them elsewhere through `Registry.HandleEvent`, and may be taken on several queues, as a registry of events alone may be. A part must take something, may name only job kinds and schedules its registry has, so that a typo is not read as a kind on no queue, and a registry is listed at most once per queue, whole or as a part. A scheduler process whose registry has periods alone can therefore list parts that name schedules only; a part that names a job kind needs the kind registered in that process too. The registries of one queue must not share a job kind or a schedule, since either could take the message. They may share an event key or have overlapping event key prefixes (issue 23): each registry looks the key up on its own, an exact subscription before a prefix, and the loop calls every subscriber found, in the order of the queue's `Registries` and then its `Parts`. It calls the rest after one fails, so that one registry's failure does not keep the event from the others. The loop keeps no record of which subscriber succeeded, so a failure redelivers the message to all of them and each must be idempotent, as at-least-once delivery already requires. The first failure in that order settles the message; with none, the longest `requeueAfter` sends it again once. Spans and metrics do not name the subscriber; a failure after the first is logged. The subscribers of one key run in turn within one receive, so the visibility timeout must cover them together. `Run` merges the job kinds of a queue's registries and checks them against that queue's limits. Spans and metrics keep one `Options.Prefix` for every queue.

`Run` starts one worker per slot: as many on a queue as its concurrency. Each worker receives one message and handles it to the end before it receives again. A queue therefore never has more messages in handling than its concurrency, a queue whose workers hold long jobs does not keep the others from receiving, and no received message waits behind another while its visibility runs out. The stop signal reaches every running job, and `Run` returns after the last handler returns. `Once` handles one message, so it refuses a loop of several queues rather than pick one.

Task protection is shared by the workers, since the protector protects the whole process. Each running job with a `Spec.Protect` holds a deadline, its start plus `Spec.Protect`, and the process is protected up to the latest deadline among running jobs. Starting a job or a heartbeat calls the protector only when that deadline goes past the current protection, so a job started later extends it and one ending sooner does not shorten it. Protection is removed when the last job that holds a deadline ends, once. Each call to the protector gets a `CallTimeout` deadline, since the handler's context has none and the calls are made under the lock the workers share.

### Dispatching

The loop sends the jobs the library starts itself (units of long scheduled tasks, and the jobs of `Loop.Trigger` and `Loop.Rerun`) through `Deps.Dispatch`, a `func(ctx, m M) error`, each call within `CallTimeout`. It takes the message rather than a body, so an outbox can store the job in its own form. When `Deps.Dispatch` is nil, the loop uses its default, built by `New`: it encodes with `Codec`, maps every job kind, and the trigger kind of every schedule, to its queue, and refuses a kind no queue handles. It opens a queue on its first job and keeps it, so a `Trigger` or `Rerun` refused by its checks opens none, and `Run` seeds it with the queues it opened, so they are not opened again. A queue is opened outside the dispatcher's lock: a slow open holds up only the jobs for that queue, each until its own context ends, and a failed open is tried again on the next job. With the default, `New` rejects a long scheduled task whose unit kind is not a job kind of some queue. A caller's `Dispatch` is not held to that check, since an outbox may route a kind elsewhere. `Rerun` looks the failed job's kind up in the registries of `Deps.Queues` to find whether it is rerunnable.

### Receiving

Each worker receives one message, decodes it, and ends it in one of four ways:

| Outcome | Queue call | When |
| --- | --- | --- |
| `ack` | Delete | done, a terminal item, or an invalid body |
| `requeue` | Send, then Delete | a subscriber asks to be called again later, or another worker holds the job's lease (for the rest of it, at least a second); the delay is capped at the queue's maximum delay |
| `retry` | ChangeVisibility, doubling from `RedeliveryBase` per receive up to `RedeliveryMax`, jittered by 10% below that cap | a failure that waiting can fix |
| `keep` | none | an unreadable body, a job kind or event key without a handler; only a code fix helps, and the dead-letter queue takes it at the maximum receive count |

`Decode` returns a job, an event or a drop. An error wrapping `ErrUnreadable` keeps the message; `ErrInvalid` counts it in `<prefix>.worker.discarded` and deletes it. A drop lets the codec delete messages it recognizes but has no use for. A decoded job must have an ID without `#` and a kind; the loop treats one without as `ErrInvalid`, since the ID is a part of the item key and the kind picks the handler. Stores apply the same key rule on `Take` and `Cancel`, and also require a partition. `Requeue` sends before it deletes, so a crash in between duplicates the message instead of losing it.

### Jobs

`Store.Take` creates the item as `running` with attempt 1 and a lease. If the item exists, the loop reads it: a terminal item deletes the message, a live lease means another worker runs it and the message is sent again after the rest of the lease, and an expired lease is taken over with `Retake`. `Retake` is conditional on the attempt and failure count the loop read, so two workers that see the same expired lease cannot both take it. A takeover of an attempt that neither released nor failed counts as a failure, because the worker was killed or the handler stopped between steps; at `MaxErrors` the job fails.

While the handler runs, the loop reads the item every `Heartbeat`, keeps the message invisible for the rest of the lease, and reports the job as overdue past `Timeout`. `New` rejects a `Heartbeat` that is not shorter than `Options.Lease`: the visibility set from the lease would run out before the first heartbeat, and the message would come back while its job still holds the lease. The handler extends the lease through `Task.Checkpoint` or `Task.Step`, which also return `canceling` when someone asked to cancel. Writes are conditional on the attempt in `Claim`, which the task does not re-read: after a takeover, the old handler's writes fail with `ErrConflict` instead of overwriting the new attempt.

A handler ends the job with `Finalize` and then `Finish`. `Finalize` moves the item to `finalizing`, after which a cancel request no longer applies, and `Finish` accepts only a finalizing item. A finalizing item whose lease runs out goes back to `running` on takeover. A handler that returns nil without a terminal item leaves the message to redelivery. Returning an error counts a failure and requeues the message after the kind's backoff; `Permanent` fails the job at once. On the stop signal, `Step` and `Parallel` return `ErrReleased`, the loop writes `Release`, and the next worker takes the job without counting a failure.

`Spec.Protect` asks the `Protector` to keep the process from scale-in for that long while the job runs. It must be at least the kind's timeout, so that protection does not end while the job is expected to run. `Run` checks every kind, trigger kinds included, against `Protector.Limits`; the bounds belong to the driver (ECS allows 1 minute to 48 hours). Without a protector nothing is checked.

### Events

The registry routes an event by its key: exact subscriptions first, then prefix subscriptions. Overlapping prefixes are rejected at registration, so a key matches at most one prefix and routing does not depend on registration order. A subscriber returns a wait, `requeueAfter`, which when positive sends the message again after that wait, which keeps the worker free instead of sleeping. Like a job handler, a subscriber gets a context the stop signal does not cancel, so it finishes the message it has before `Run` returns. The loop does not extend a subscriber's visibility; the queue's visibility timeout must be longer than the longest subscriber.

`Registry.HandleEvent` is the same routing for a caller that receives the messages itself. It has no service, prefix or providers, so it emits nothing and returns what the loop would act on: nil for a handled event or a drop, an error wrapping `ErrInvalid` for a body the loop would count and delete, and an error for everything the loop would leave to redelivery. A `requeueAfter` and a missing subscriber are plain errors there; telling them apart would need exported names, which wait for a caller that needs them. A missing subscriber cannot be a compile-time error, since subscriptions are keyed by strings at run time and the sender picks the key; `Registry.Subscribed` lets a caller check every key it expects at start or in a test, as `Registry.Spec` does for job kinds.

### Scheduled tasks

A `Period` names a scheduled task and gives its period, which divides a day into whole minutes. `Loop.Trigger` reads the periods from the registries given to `NewRegistry`, so the scheduler process builds the same loop, and may give it registries with periods alone. It calls `Trigger` with the schedule name and, optionally, a scheduled time and an attempt. `Trigger` sends the job that `RunCodec.Trigger(service, kind, schedule, at, attempt, scheduledAt)` builds, whose ID derives from those arguments, so a second trigger for the same period finds the item and is dropped. It refuses a time in the future, a time older than `Retention`, and a terminal run unless `--attempt` asks for a retry within `RetryWindow`. The arguments are checked before the store is read, and the job goes to the dispatcher only after every check passes, so a wrong command touches no queue. `Rerun` does the same: it checks the key, reads the store for the status and the kind, and dispatches last.

A short task, registered with `AddScheduledFunc`, runs inside the trigger job. It writes no checkpoint, so its lease is not extended: the trigger job takes the lease given to `AddScheduledFunc`, or `Options.Lease` when zero, and the run must end within it. Past it, another worker that receives the message takes the same period over and runs it alongside. The heartbeat keeps the message hidden for the rest of the lease, as for any job. A long task, registered with `AddScheduledJobs`, lists units for the period and sends one job per unit, built by `RunCodec.Scheduled` with an ID derived from the schedule, the scheduled time and the unit key, so that each unit is retried and reported on its own.

### Stored item

`dynamostore` keeps one item per job at `pk = <partition>#JOB#<job ID>` and `sk = JOB`. Library attributes are fixed names; The meta that `ItemCodec.Fields` returns adds string attributes and is rejected if a key collides with them. Times use `2006-01-02T15:04:05.000000Z07:00` in `Options.Location`, which sorts as a string when the offset is fixed. Terminal writes set `expires_at` to the end time plus `Retention` for DynamoDB TTL.

The three writes that fail a job (a permanent failure, a failure at the limit, a takeover at the limit) also copy `service` into `failed_in`. A global secondary index on `failed_in` and `finished_at` then holds failed items alone, and `Failed` queries it for one service, newest first. The index trails the table and projects keys only, so `Failed` reads each job back with a consistent read and leaves out one that is gone or no longer failed. `Failed` is a method of the store drivers, as `Cancel` is, and not of `Store`: the loop does not call it, and a caller's own store need not have it. `storetest` fixes its behavior for `memstore` and `dynamostore`.

### Telemetry

Names start with `Options.Prefix`. `<prefix>.worker.queue` and the `queue` log key carry the configured queue name. `<prefix>.job.lease_expired` and `<prefix>.job.overdue` are booleans set to `true`, `<prefix>.job.status` is the terminal status, `<prefix>.worker.outcome` is one of the four outcomes, and `<prefix>.worker.receive_count` is an integer. Log filters and alarms read these values, so tests fix them.

Each received message is one `worker.handle` span and one record of `<prefix>.worker.handle.duration`, timed with `Deps.Now`. `<prefix>.worker.error` and `<prefix>.worker.requeue_reason` take their values from closed lists, and `<prefix>.worker.last_receive` is set when a `retry` or `keep` ends the last receive `QueueLimits.MaxReceives` allows. Failures have no counter: they are counted from the histograms by attribute, so a rate and its total come from one metric. A job that never returns records no histogram, so a takeover that counts a failure and a take that runs past its timeout have counters, `<prefix>.worker.lease_expired` and `<prefix>.worker.overdue`. `<prefix>.job.status` and `<prefix>.job.duration` come from the receive that ended the job, and only when the attempt is its own: a handler whose job was taken over finds the item ended by the newer attempt and reports neither.

`Options.Semconv` adds the OpenTelemetry messaging conventions to the handle span and two of their metrics. The queue driver supplies `messaging.system.name` through `QueueLimits.System`, so `internal/worker` names no messaging system, and `Run` rejects `Semconv` on a queue that reports none. [operability.md](operability.md) says how an operator reads them and what to alarm on.

## Alternatives considered

- A message type defined by the library, with the application's fields in a map. Rejected because handlers would parse their own payload out of an untyped value on every call, and the application's existing message format would have to change. A type parameter keeps the application's type and its fields.
- Using the queue's visibility alone as the lease, without a store. Rejected because visibility cannot be read by others, ends with the message, and has an upper bound (12 hours on SQS), so a long job could not be observed, cancelled or taken over safely.
- One driver interface covering both the queue and the store. Rejected because they fail independently and are replaced independently; the in-memory drivers also test them separately.
- Replacing the library's own telemetry names with the OpenTelemetry messaging conventions. Rejected because those conventions are in development and renamed `messaging.system` between two releases, so they cannot be the contract dashboards rely on. `Options.Semconv` adds them beside the library's names, written out at one release; only the handle span, which can have one name, is renamed.
- Reading `OTEL_SEMCONV_STABILITY_OPT_IN`. Rejected because that variable is for instrumentations that emitted the conventions of v1.24.0 or earlier.
- Listing failed jobs with a Scan. Rejected because it reads the whole table for a handful of items.
- A second item per failed job, written in a transaction, as the list. Rejected because it doubles the write and adds a transactional call to the driver's API for what an index does.
- Indexing running items too, to list them. Rejected for now because it adds an index write when a job is taken and another when it ends, for every job, and no caller needs the list.
- Hard-coding SQS limits in the loop. Rejected so that `internal/worker` has no AWS knowledge; `Queue.Limits` and `Protector.Limits` let each driver state its bounds and `Run` checks every job kind against them.
- Options given to `NewRegistry`. Rejected because the loop's settings, such as `Heartbeat`, are known only when the loop is built, and two sources of options could disagree.
- Publishing the backoff and redelivery calculations and the trigger handler. Rejected because `Loop.Once` shows their effects on the queue, which is what callers rely on; the formulas stay free to change.
- Fixed loop timings (receive wait, retry wait, redelivery cap, call timeout). Rejected because queues other than SQS, and tests, need other values; the values that the queue bounds are checked against its `QueueLimits`.
- Extending a short scheduled task's lease on each heartbeat while it runs. Rejected because a hung task would then hold its period forever; a lease set per task keeps the bound explicit, as checkpoints do for jobs.
- Canceling a subscriber's context on the stop signal. Rejected because the message then used up a receive and ran again, while a job handler on the same signal finishes its step.
- Opening the queues in `New`. Rejected because `Trigger` and `Rerun` are methods of the loop: a command process would then open every queue, and a wrong command would touch them before its checks. The default dispatcher opens a queue only on the first job for the same reason.
- For a kind on several queues, sending to the first queue in `Deps.Queues` order, or a field naming the destination. Rejected for a refusal: the first is an order nobody reads as a rule, and the second adds a setting for a case no user has.
- A dispatcher given a queue name and an encoded body. Rejected because an outbox needs the job itself to store it its own way; a dispatcher that sends bytes can still encode with the `Codec`.
- One list of registries shared by every queue in `Deps.Queues`. Rejected because every queue would then handle every kind; listing registries per queue keeps a kind on the queues meant for it.
- Queue drivers in `Deps.Queues` instead of names. Rejected because opening the queues then happens before the loop can check them, and a missing queue could not be reported by its configured name.
- A registry view, `Registry.Select(...)`, listed in `Registries` instead of `Parts`. Rejected because the view would be a `*Registry` and its alias would expose `AddJob`, `Subscribe` and `HandleEvent` on what is only a selection; `Part` is data and adds no method.
- Leaving a job kind of a parted registry on no queue, kept like a kind no registry has. Rejected because the mistake would surface only when `Trigger` or `Rerun` is called or the dead-letter queue fills; the configuration check can name it at `New`.
- Selecting events per key or prefix in a part. Not done because the two cases in issue 21 need only events apart from jobs, and it would redefine the exact-before-prefix lookup and the overlap check per queue. A part takes all of its registry's subscriptions or none.
- Registrations checked across registries as they are made. Rejected because a registry does not know which queues it will serve; `New` and `Run` check the registries of each queue together.

## Risks and open questions

- The API may change before v1, in particular the split between `Codec`, `RunCodec` and `ItemCodec` and the fields of `Options`.
- The DynamoDB and SQS drivers have been run only against an emulator (LocalStack 4.4.0), not against AWS. The `dynamostore` wire tests fix the requests `Take` and `Get` send; `sqsqueue` has no wire tests.
- SQS hides a message for at most 12 hours from its first receive. A job longer than that keeps its item lease, but its message is received and sent again by other workers every few minutes, with a warning on every heartbeat.
- Event subscriptions added after `Run` opens the queues are not checked across the registries of a queue, and they must not be added while `Run` reads them.
- Whether to export the routes (job kind to queue) that `New` computes, for callers that write jobs through their own outbox and need the destination the loop uses. Not decided (2026-12-05, issue 21). Deciding needs a caller with an outbox that cannot use `Deps.Dispatch` alone, and a choice between a function of `Deps.Queues` and `Options` and a method of `Loop`.
- A failed `Protect` is logged and tried again at the next heartbeat; the job runs unprotected in between. A failed `Unprotect` is tried again before the next receive.

## Verification

- Unit tests on `internal/worker` run the loop on `memqueue` and `memstore` with a fake clock, and use `testing/synctest` for the heartbeat. They follow the common uses: a job run to the end, retries and the failure limit, a duplicate delivery, heartbeat, stop and protection, events, scheduled tasks and reruns. Configuration tests build a loop from three queues with their own concurrency through a recording `OpenQueue`, and check every rejection of the configuration check by its literal error. Other tests show that `Run` tries every queue, names every one it can't open with each cause, opens all of them before checking any queue's limits, and gives each `OpenQueue` call its own `CallTimeout`. An `sqsqueue` unit test shows that `Resolve` fails on a missing queue. With three in-memory queues under `testing/synctest`, `Run` tests show that a queue holds at most its concurrency in handling, that a full queue does not keep the others from receiving, and that stopping releases every running job. Dispatch tests on two in-memory queues show that units of a long scheduled task and a rerun reach the queue of their kind, that a trigger job reaches the queue of its schedule, that `Deps.Dispatch` receives the units instead of a queue, that the default opens a queue once, on its first job, and that a `Trigger` or `Rerun` refused by its checks opens no queue. Part tests split one registry over two queues, as in issue 21: the default dispatcher, `Trigger` and `Rerun` send each kind and trigger to the queue whose part names it, `Run` handles a job or event only on the queue that takes it and keeps the others, a long scheduled task in one part sends its units to the queue of the other part, a registry with periods alone routes `Trigger` through a part, a job kind added after `New` to a parted registry stops `Run`, a part's names are copied by `New`, and every rejection of a part is checked by its literal error. Tests with two registries of one queue subscribed to the same key, as in issue 23, show that both are called in order, also after the first fails, that the message is deleted only after both return nil, that one failure extends the visibility and calls both again on redelivery, that the first failure settles the message, that the longest `requeueAfter` is used, and that a second failure is logged. A protection test with overlapping jobs shows protection held until the last one ends and removed once.
- `internal/storetest` is one conformance suite run against `memstore` and, when `GOBWORKER_AWS_ENDPOINT` is set, against `dynamostore` on a fresh table. `internal/queuetest` is the same for queues, run against `memqueue` and `sqsqueue`: receive counts, showing a message again, deleting, requeueing, and giving a message up at the receive limit. The `dynamostore` and `sqsqueue` integration tests run only on a local emulator, not in CI.
- Wire tests fix, with literal values, the DynamoDB keys, attribute names, time strings and expressions that `Take` and `Get` send. Observe tests fix the span names, metric names, attribute names and their values.
- `go vet`, `go test`, `go test -race -short` and `golangci-lint` run in CI.
