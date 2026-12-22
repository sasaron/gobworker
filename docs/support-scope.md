# Support scope

The library promises and requires the following, whatever the drivers are:

- Delivery is at least once. A message can be handled twice, so handlers must be idempotent. The library does not record which events a subscriber has handled. `EventKey` only derives the key that the subscriber stores
- `Options.Location` must have a fixed offset, because stores compare lease times as strings. A location whose offset changes between 1970 and 2100 is rejected. That includes a location that has since dropped daylight saving time
- Handlers, subscribers, the codecs, `Now` and `Rand` must be safe for concurrent use when a queue has a concurrency above 1 or when there are several queues
- A job handler must write each checkpoint before its lease runs out. After the lease runs out, another worker takes the job over, and both workers run the job at the same time. A short scheduled task writes no checkpoint, so it must end within the lease given to `AddScheduledFunc` (`Options.Lease` when that lease is zero)
- The queue needs a redrive policy and a visibility timeout that is longer than the longest subscriber, as described under [sqsqueue](deployment.md#sqsqueue)
- The clocks of the workers must be synchronized, because each worker compares leases with its own clock
- A scheduled task whose period is shorter than a day is not retried when a run fails. The next run does the work
- A handler that runs past `Timeout` is not stopped. The job is marked as overdue in the telemetry
- A store that keeps failing uses up the message's receives, and the message can move to the dead-letter queue
- The API may change before v1

The current drivers have the limits below. Another driver can widen each of them:

- The only queue driver is for SQS standard queues, which give no ordering. Jobs and events may arrive in any order
- The only persistent store is DynamoDB
- Waits and leases stay within the SQS limits. A lease and `RedeliveryMax` are at most 12 hours, a backoff step is at most 15 minutes, and `ReceiveWait` is at most 20 seconds. A subscriber's `requeueAfter` and the wait for another worker's lease are cut to 15 minutes
- SQS keeps a message hidden for at most 12 hours from its first receive, and extending the visibility does not reset that. For a job that runs longer, extending fails with a warning on every heartbeat. Each time another worker receives the message, that worker sends it again for later. The item's lease still keeps the job with its worker, so the job runs to the end
- `ecsprotect` protects only tasks that were started by an ECS service
- The DynamoDB and SQS drivers have been run against LocalStack 4.4.0 only, not against AWS

Registration (`AddJob`, `Subscribe`, `SubscribePrefix`, `AddScheduledFunc`, `AddScheduledJobs`) rejects the following. These rules need neither options nor drivers:

- A `Spec` without a handler
- A `Spec` with a negative lease, timeout, protection, max errors or backoff step
- A `Spec` whose `Protect` is shorter than its own `Timeout`
- A short scheduled task without a function or with a negative lease
- A long scheduled task without a kind or a unit lister
- An empty or repeated job kind, overlapping event prefixes, and a key subscribed twice
- A schedule that is not in the list given to `NewRegistry`, and periods that are not whole minutes dividing a day

`New` rejects the following. `New` knows the options but opens nothing:

- `Options` with a negative duration or count, or with a `Location` whose offset changes between 1970 and 2100
- A `Deps.Queues` with no queue
- A queue without a name, or with neither a registry nor a part
- A nil registry, or a registry listed twice for a queue, whole or as a part
- A repeated queue name, or a negative concurrency
- Registries of one queue that share a job kind or a schedule
- A job kind or a schedule on two queues
- A part with no registry, or a part that takes nothing
- A part that names a job kind or a schedule that its registry lacks
- A part that names the same job kind or schedule twice
- A job kind or schedule of a registry listed in `Parts` that no queue takes
- A job kind that is the trigger kind of a schedule, on its own queue or on another
- Without `Deps.Dispatch`, a long scheduled task whose unit kind no queue handles
- Missing dependencies

`Run` and `Once` reject the following before they handle a message, once the queues are open:

- Queues that `Deps.OpenQueue` cannot open, such as missing queues when the opener checks that they exist (`sqsqueue.Resolve` does). Every configured queue is tried, each within `Options.CallTimeout`, and all the queues that failed are named in one error
- `Spec.Protect` shorter than the timeout taken from `Options`
- A job kind or a short scheduled task whose lease, or one of whose backoff steps, is longer than the queue driver allows
- `ReceiveWait` or `RedeliveryMax` beyond the queue driver's limits
- `Spec.Protect` outside the protector's limits (ECS: 1 minute to 48 hours). Trigger kinds are checked too. Without a protector the limits are not checked
- A listed schedule without a handler
- Periods without a `RunCodec`
- Job kinds or schedules that were registered after `New`. The routes of `Trigger` and `Rerun` would miss them. `New` keeps its own copy of `Deps.Queues`. Event subscriptions may still be added

`Trigger` and `Rerun` reject a missing `RunCodec` and wrong arguments before they touch the store or the queue. `dynamostore.New` also rejects the `Options` that `New` would reject.

The following are rejected at run time, on each message:

- A decoded job whose ID is empty or contains `#`, or whose kind is empty. The loop counts the message in `<prefix>.worker.discarded` and deletes it
- A job without a partition, or a job with meta keys that collide with the store's own attributes. The take fails, the message is retried, and the message ends in the dead-letter queue
