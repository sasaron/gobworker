# Support scope

What the library promises and requires, whatever the drivers:

- Delivery is at least once. A message can be handled twice, so handlers must be idempotent. The library does not record which events a subscriber has handled; `EventKey` only derives the key the subscriber stores
- `Options.Location` must have a fixed offset. A location whose offset changes between 1970 and 2100 is rejected, including one that has since dropped daylight saving time. Stores compare lease times as strings
- With a concurrency above 1 or several queues, handlers, subscribers, the codecs, `Now` and `Rand` must be safe for concurrent use
- A job handler must checkpoint more often than its lease. Past the lease another worker takes the job over, and both run at the same time. A short scheduled task writes no checkpoint, so it must end within the lease given to `AddScheduledFunc` (`Options.Lease` when zero)
- The queue needs a redrive policy and a visibility timeout longer than the longest subscriber, as under [sqsqueue](deployment.md#sqsqueue)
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
