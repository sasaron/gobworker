# Deployment

## Drivers

### dynamostore

The table needs these keys. The item key is `pk = <partition>#JOB#<job ID>` and `sk = JOB`.

| Attribute | Type | Role |
| --- | --- | --- |
| `pk` | S | partition key |
| `sk` | S | sort key |
| `expires_at` | N | TTL attribute, set on terminal items to the end time plus `Retention` |
| `failed_in` | S | partition key of the index `failed`: the service, set on failed items only |
| `finished_at` | S | sort key of the index `failed` |

`Failed` needs a global secondary index named `failed` on `failed_in` and `finished_at` that projects keys only. Only failed items have `failed_in`, so the index holds nothing else and costs one index write per failed job. Without `Failed`, the index is not needed.

Other attributes are written by the driver: `service`, `kind`, `status`, `payload`, `created_at`, `finished_at`, `lease_until`, `attempt`, `failures`, `released_attempt`, `failure_attempt`, `failure_reason`, `result`, `total`, `succeeded`, `failed` and `failed_in`. `ItemCodec` may add string attributes through the meta that `Fields` returns; a key that collides with these is rejected. Times are written as `2006-01-02T15:04:05.000000Z07:00` in `Options.Location`.

Enable TTL on `expires_at` to delete finished items. IAM actions on the table: `dynamodb:PutItem`, `dynamodb:GetItem` and `dynamodb:UpdateItem`, and `dynamodb:Query` on the index for `Failed`.

### sqsqueue

IAM actions on the queue: `sqs:SendMessage`, `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:ChangeMessageVisibility`, plus `sqs:GetQueueUrl` and `sqs:GetQueueAttributes` for `Resolve`. A process that only sends, such as a scheduler, needs `sqs:SendMessage` and the two actions of `Resolve`. On a queue encrypted with a customer managed KMS key, a process that sends also needs `kms:GenerateDataKey` and `kms:Decrypt` on the key, and one that receives needs `kms:Decrypt`. The loop does both: it sends a message again after a `requeueAfter`.

The queue needs:

- A redrive policy to a dead-letter queue. Messages the loop keeps, such as an unreadable body or a kind without a handler, leave the queue only through it, or when the queue's retention period ends and the message is deleted. A job that fails is not one of them: it ends as a `failed` item and its message is deleted. `Resolve` reads the policy's `maxReceiveCount`, and `Run` logs a warning for a queue that reports no receive limit: one without a policy, or one built with `New`
- A visibility timeout longer than the longest subscriber. Nothing extends the visibility while a subscriber runs; for jobs the loop sets it from the lease
- A receive wait (`Options.ReceiveWait`) of at most 20 seconds, which `Run` checks

### ecsprotect

Sets ECS task scale-in protection while any job runs, and removes it when the last one ends. Protection does not stop Fargate task retirement or Spot interruption; see [internal/ecsprotect/README.md](../internal/ecsprotect/README.md).

## Stopping

The library installs no signal handler. Cancel the context given to `Run` on SIGTERM and SIGINT, for example with `signal.NotifyContext`.

- A waiting receive returns at once
- Every running job gets the stop signal through `Task.Stopping`, `Step` and `Parallel`. Its context is not canceled. It finishes the current step, and the loop releases the job and sends it again without counting a failure
- A handler that does not watch the stop signal, such as a short scheduled task, runs to its end
- A subscriber's context is not canceled either, and has no deadline. It finishes the message it has, which is then deleted or kept by its result. A subscriber stopped before it returns leaves its message undeleted: it becomes visible again after the queue's visibility timeout, is handled from the start, and uses one of the receives before the dead-letter queue
- `Run` returns after every running handler returns. There is no time limit

Give the process manager a stop timeout longer than this estimate: the longest of a job's steps, a subscriber and a short scheduled task, plus two `Options.CallTimeout` (10 seconds each by default) for releasing the job and requeueing its message, plus at most one more `CallTimeout` for removing protection, or the protector's own call timeout when that is shorter (10 seconds in `ecsprotect`). A heartbeat running when the handler returns adds up to two more `CallTimeout`. On ECS on Fargate, `stopTimeout` defaults to 30 seconds and is at most 120 seconds; the fixed part of the estimate uses up the default 30 seconds, so set it higher. A process killed before that, by SIGKILL or out of memory, leaves the job to its lease: after the lease runs out, the next worker that receives the message takes the job over and counts one failure.

## Running outside ECS

The loop needs no ECS. Without `ECS_AGENT_URI`, `ecsprotect.FromEnv` returns false; with a nil `Deps.Protector` nothing is protected and `Spec.Protect` is not checked against limits.

- systemd sends SIGKILL after `TimeoutStopSec` (90 seconds unless the manager's `DefaultTimeoutStopSec` says otherwise), and supervisord after `stopwaitsecs` (10 seconds by default). Raise both to the stop timeout above
- A worker stopped by a signal exits with status 0. systemd's `Restart=` defaults to `no`, and supervisord's `autorestart` to `unexpected` with exit code 0 expected; use `Restart=always` and `autorestart=true` to keep workers running
- Stop with SIGTERM or SIGINT, or whatever signal your program turns into the cancellation. A signal it does not handle, such as SIGHUP or SIGQUIT by default, ends the process at once, and the job is not released
- Credentials and region come from the AWS SDK's default chain: environment variables, the shared config files, or an instance role. An EC2 instance profile gives credentials but not the region; set `AWS_REGION`
- Start a scheduled task with `<binary> schedule <name>` from a systemd timer or cron at each period boundary in `Options.Location`. The job ID comes from the period, so a second trigger for the same period is dropped. Without a time the trigger runs the period that contains now; pass the scheduled time to run a missed period
- A systemd timer fires anywhere within `AccuracySec` (1 minute by default) after its calendar time, so a task with a one-minute period can fire in the next period and skip one. Set it to a second:

  ```ini
  [Timer]
  OnCalendar=*:0/1
  AccuracySec=1s
  ```
