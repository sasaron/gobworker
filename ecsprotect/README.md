# ecsprotect

A `gobworker.Protector` that sets Amazon ECS task scale-in protection through the ECS agent endpoint while a job runs.

- `FromEnv` reads `ECS_AGENT_URI` and reports false outside ECS
- Protection works only for tasks started by an ECS service
- The task role needs `ecs:GetTaskProtection` and `ecs:UpdateTaskProtection`
- For now the loop's queues together may handle only one message at a time with a protector; `gobworker.New` rejects a configuration that allows more

## What protection does not stop

ECS documents scale-in protection against service Auto Scaling scale-in and deployments only. Other stops, such as Fargate task retirement and Fargate Spot interruption, are not covered. ECS stops a task as `docker stop` does: the container's stop signal (SIGTERM by default), then SIGKILL after `stopTimeout` (on Fargate 30 seconds by default and at most 120 seconds). The process cannot tell these stops apart from a deployment.

A protected job therefore still has to survive a forced stop: a step that does not end within `stopTimeout` is killed, and the job is taken over after its lease with one failure counted, rerunning that step. Timing such stops, for example with Amazon EC2 event windows or by deploying before a scheduled retirement, is left to infrastructure operations.

See [Protect your Amazon ECS tasks from being terminated by scale-in events](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-scale-in-protection.html) and [Task retirement and maintenance for AWS Fargate](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-maintenance.html).
