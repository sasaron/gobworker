# Deployment

## Drivers

### dynamostore

The table needs the keys in the table below. Each job is one item, with the key `pk = <partition>#JOB#<job ID>` and `sk = JOB`.

| Attribute | Type | Role |
| --- | --- | --- |
| `pk` | S | partition key |
| `sk` | S | sort key |
| `expires_at` | N | TTL attribute, set on terminal items to the end time plus `Retention` |
| `failed_in` | S | partition key of the index `failed`: the service, set on failed items only |
| `finished_at` | S | sort key of the index `failed` |

`Failed` needs a global secondary index named `failed`. The index is on `failed_in` and `finished_at`, and it projects keys only. Only failed items have `failed_in`, so the index holds nothing but failed items and costs one index write for each failed job. A service that does not use `Failed` does not need the index.

The driver writes these other attributes: `service`, `kind`, `status`, `payload`, `created_at`, `finished_at`, `lease_until`, `attempt`, `failures`, `released_attempt`, `failure_attempt`, `failure_reason`, `result`, `total`, `succeeded`, `failed`, `failed_in` and `take_token`. `ItemCodec` may add string attributes through the meta that `Fields` returns. A meta key that collides with one of the driver's attributes is rejected. Times are written as `2006-01-02T15:04:05.000000Z07:00` in `Options.Location`.

Enable TTL on `expires_at` so that DynamoDB deletes finished items. The driver needs these IAM actions on the table: `dynamodb:PutItem`, `dynamodb:GetItem` and `dynamodb:UpdateItem`. `Failed` also needs `dynamodb:Query` on the index.

### sqsqueue

The driver needs these IAM actions on the queue: `sqs:SendMessage`, `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:ChangeMessageVisibility`. `Resolve` also needs `sqs:GetQueueUrl`, and it reads the redrive policy with `sqs:GetQueueAttributes`. A process that only sends, such as a scheduler, needs `sqs:SendMessage` and `sqs:GetQueueUrl`.

`Resolve` works without `sqs:GetQueueAttributes`. When SQS denies the call, `Resolve` returns a queue whose receive limit is unknown, and `Run` logs a warning with the reason at start. A worker on such a queue loses two things:

- `last_receive` is never set, so nothing shows that a message is about to be given up
- `Run` cannot warn about a queue without a redrive policy

The queue still moves a message to its dead-letter queue as the redrive policy says. Only a denial is passed over. Any other failure of the call, such as a throttle or a timeout, still fails `Resolve`, because it may not happen at the next start and the worker's telemetry would then differ from one start to the next.

On a queue that is encrypted with a customer managed KMS key, a process that sends also needs `kms:GenerateDataKey` and `kms:Decrypt` on the key, and a process that receives needs `kms:Decrypt`. The loop does both, because it sends a message again after a `requeueAfter`.

The queue needs:

- A redrive policy to a dead-letter queue. The loop keeps some messages, such as a message with an unreadable body or a job of a kind without a handler. A kept message leaves the queue only through the redrive policy, or when the queue's retention period ends and the message is deleted. A job that fails is not kept in this way: the job ends as a `failed` item and its message is deleted. `Resolve` reads the policy's `maxReceiveCount`. `Run` logs a warning for a queue that reports no receive limit, which is a queue without a policy or a queue built with `New`
- A visibility timeout that is longer than the longest subscriber. Nothing extends the visibility while a subscriber runs. For jobs, the loop sets the visibility from the lease
- A receive wait (`Options.ReceiveWait`) of at most 20 seconds. `Run` checks this

### ecsprotect

`ecsprotect` sets ECS task scale-in protection while any job runs, and removes the protection when the last job ends. Protection does not stop Fargate task retirement or Spot interruption. See [internal/ecsprotect/README.md](../internal/ecsprotect/README.md).

## Stopping

The library installs no signal handler. Cancel the context that you gave to `Run` on SIGTERM and SIGINT, for example with `signal.NotifyContext`. After the context is canceled:

- A receive that is waiting returns at once
- Every running job gets the stop signal through `Task.Stopping`, `Step` and `Parallel`. The job's context is not canceled. The job finishes its current step. The loop then releases the job and sends its message again, without counting a failure
- A handler that does not watch the stop signal, such as a short scheduled task, runs to its end
- A subscriber's context is not canceled either, and it has no deadline. The subscriber finishes the message that it has, and the message is then deleted or kept according to the subscriber's result. If the subscriber is stopped before it returns, its message is not deleted. The message becomes visible again after the queue's visibility timeout, is handled from the start, and uses up one of the receives before the dead-letter queue
- `Run` returns after every running handler has returned. There is no time limit

Give the process manager a stop timeout that is longer than this estimate, which is the sum of these parts:

- The longest of these three: one step of a job, a subscriber, and a short scheduled task
- Two `Options.CallTimeout` (10 seconds each by default), for releasing the job and for requeueing its message
- At most one more `CallTimeout` for removing protection, or the protector's own call timeout when that is shorter (10 seconds in `ecsprotect`)
- Up to three more `CallTimeout` when the signal arrives while the loop takes a job
- Up to two more `CallTimeout` when a heartbeat is running at the moment the handler returns

On ECS on Fargate, `stopTimeout` defaults to 30 seconds and is at most 120 seconds. The fixed parts of the estimate use up the default 30 seconds, so set `stopTimeout` higher.

A process that is killed before then, by SIGKILL or by running out of memory, leaves the job to its lease. After the lease runs out, the next worker that receives the message takes the job over and counts one failure.

## Running outside ECS

The loop does not need ECS. Without `ECS_AGENT_URI`, `ecsprotect.FromEnv` returns false. With a nil `Deps.Protector`, nothing is protected, and `Spec.Protect` is not checked against limits.

- systemd sends SIGKILL after `TimeoutStopSec`, which is 90 seconds unless the manager's `DefaultTimeoutStopSec` says otherwise. supervisord sends SIGKILL after `stopwaitsecs`, which is 10 seconds by default. Raise both to the stop timeout above
- A worker that is stopped by a signal exits with status 0. systemd's `Restart=` defaults to `no`. supervisord's `autorestart` defaults to `unexpected`, with exit code 0 expected. To keep workers running, use `Restart=always` and `autorestart=true`
- Stop the worker with SIGTERM or SIGINT, or with whatever signal your program turns into the cancellation. A signal that the program does not handle, such as SIGHUP or SIGQUIT by default, ends the process at once, and the job is not released
- Credentials and the region come from the AWS SDK's default chain: environment variables, the shared config files, or an instance role. An EC2 instance profile gives credentials but not the region, so set `AWS_REGION`
- Start a scheduled task with `<binary> schedule <name>` from a systemd timer or from cron, at each period boundary in `Options.Location`. The job ID is derived from the period, so a second trigger for the same period is dropped. Without a time argument, the trigger runs the period that contains the current time. Pass the scheduled time to run a period that was missed
- A systemd timer fires anywhere within `AccuracySec` (1 minute by default) after its calendar time. A task with a one-minute period can therefore fire in the next period and skip one. Set `AccuracySec` to a second:

  ```ini
  [Timer]
  OnCalendar=*:0/1
  AccuracySec=1s
  ```
