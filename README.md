# gobworker

[![release](https://img.shields.io/github/v/release/sasaron/gobworker)](https://github.com/sasaron/gobworker/releases)
[![go.dev docs](https://img.shields.io/badge/go.dev-docs-007d9c?logo=go&logoColor=white)](https://pkg.go.dev/github.com/sasaron/gobworker)
[![ci](https://img.shields.io/github/actions/workflow/status/sasaron/gobworker/ci.yml?branch=main&label=ci&logo=github)](https://github.com/sasaron/gobworker/actions/workflows/ci.yml)
[![openssf scorecard](https://api.scorecard.dev/projects/github.com/sasaron/gobworker/badge)](https://scorecard.dev/viewer/?uri=github.com/sasaron/gobworker)

Run long jobs, event handlers and scheduled tasks from one message queue, with each job's state kept in a key-value store.

A job message creates a job item, which the worker holds with a lease while the handler runs and renews from the handler's checkpoints. A crashed worker's lease runs out and another worker takes the job over; a failed job is retried with backoff up to a limit. Event messages go to subscribers, and scheduled tasks run once per period under a job ID derived from the period, so a second trigger for the same period is dropped. Drivers are provided for Amazon SQS, Amazon DynamoDB, Amazon ECS task scale-in protection, and in-memory ones for tests.

## Requirements

- Go 1.26 or later
- For the AWS drivers: an SQS standard queue, a DynamoDB table with the keys in [docs/deployment.md](docs/deployment.md#dynamostore), and for `ecsprotect`, an ECS task with the agent endpoint (`ECS_AGENT_URI`)

## Install

```sh
go get github.com/sasaron/gobworker
```

The packages to import are under `pkg/`:

- `github.com/sasaron/gobworker/pkg/gobworker`: the loop, the registry and the interfaces
- `github.com/sasaron/gobworker/pkg/dynamostore`: job items in Amazon DynamoDB
- `github.com/sasaron/gobworker/pkg/sqsqueue`: Amazon SQS queues
- `github.com/sasaron/gobworker/pkg/ecsprotect`: Amazon ECS task scale-in protection
- `github.com/sasaron/gobworker/pkg/memstore` and `github.com/sasaron/gobworker/pkg/memqueue`: in-memory drivers for tests
- `github.com/sasaron/gobworker/pkg/cloudevent`: optional, events in the JSON format of CloudEvents

Their types are aliases of the implementation under `internal/`, whose doc comments describe the fields and methods.

## Usage

The library is generic over your job message type. The type tells the library its partition (for example a tenant), job ID and kind; a `Codec` turns queue bodies into messages and back, and an `ItemCodec` turns messages into stored fields. A service with scheduled tasks or reruns also gives a `RunCodec`, which builds the jobs the library starts itself, triggers, units of long scheduled tasks and reruns, and derives their job IDs.

```go
type Job struct {
	Tenant, ID, Kind string
	Payload          []byte
}

func (j Job) JobRef() gobworker.Ref {
	return gobworker.Ref{Partition: j.Tenant, ID: j.ID, Kind: j.Kind}
}
```

Register job kinds, event subscriptions and scheduled tasks, then run the loop:

```go
opts := gobworker.Options{Prefix: "myapp"}
periods := []gobworker.Period{
	{Name: "cleanup", Every: 24 * time.Hour},
	{Name: "nightly-import", Every: 24 * time.Hour},
}
reg := gobworker.NewRegistry[Job](periods...)

_ = reg.AddJob("import", gobworker.Spec[Job]{
	Handler: func(ctx context.Context, t *gobworker.Task[Job]) error {
		for i := range batches {
			canceled, err := t.Step(ctx, func(ctx context.Context) (gobworker.Progress, error) {
				return importBatch(ctx, t.Message, i)
			})
			if err != nil || canceled {
				return err
			}
		}
		if err := t.Finalize(ctx); err != nil {
			return err
		}
		return t.Finish(ctx, "")
	},
	Protect: time.Hour,
	Timeout: time.Hour,
})
_ = reg.Subscribe("item.changed", onItemChanged)
// A short task runs inside its trigger job; a long one sends one job per unit, here one per tenant.
_ = reg.AddScheduledFunc("cleanup", 0, cleanup)
_ = reg.AddScheduledJobs("nightly-import", "import", importUnits)

store, err := dynamostore.New[Job](dynamodb.NewFromConfig(cfg), "jobs", itemCodec{}, opts)
if err != nil {
	return err
}
sqsClient := sqs.NewFromConfig(cfg)
d := gobworker.Deps[Job]{
	Service: "reports", Options: opts, Store: store,
	Queues: []gobworker.QueueConfig[Job]{
		{Name: "jobs", Registries: []*gobworker.Registry[Job]{reg}},
	},
	OpenQueue: func(ctx context.Context, name string) (gobworker.Queue, error) {
		return sqsqueue.Resolve(ctx, sqsClient, name)
	},
	Codec: codec{}, RunCodec: runCodec{},
}
if p, ok := ecsprotect.FromEnv(); ok {
	d.Protector = p
}
loop, err := gobworker.New(d)
if err != nil {
	return err
}
if len(os.Args) > 1 && os.Args[1] == "schedule" {
	return loop.Trigger(ctx, os.Args[1:])
}
return loop.Run(ctx)
```

A scheduler (for example a cron task) starts the same binary with `schedule <name> [<scheduled time> [--attempt <n>]]`, and `Loop.Trigger` sends the job that runs the task once. `Loop.Rerun(ctx, partition, jobID)` sends a failed job of a kind marked `Rerunnable` again under a new job ID. `New` opens nothing: `Run` and `Once` open the queues, and `Trigger` and `Rerun` open a queue only for the job they send, after every check has passed, so a command refused by its checks touches no queue. A scheduler process may build its registries with the periods alone, without handlers, so that it opens nothing the handlers need. Its `Parts` may then name schedules only: a part that names a job kind is rejected unless that process registers the kind too.

By default `Trigger`, `Rerun` and the units of long scheduled tasks go to the queue that takes the job's kind, through a whole registry or a part. Set `Deps.Dispatch` to route them yourself, for example through your own outbox.

## Guides

- [docs/jobs.md](docs/jobs.md): sending jobs, canceling them and listing the failed ones
- [docs/events.md](docs/events.md): idempotent subscribers, events as CloudEvents, and handling events outside the loop
- [docs/configuration.md](docs/configuration.md): queues and registries, `Options` and the telemetry names
- [docs/deployment.md](docs/deployment.md): the DynamoDB table, the SQS queue and their IAM actions, ECS task protection, stopping, and running outside ECS
- [docs/support-scope.md](docs/support-scope.md): what the library promises and requires, the limits of the current drivers, and what is rejected and when
- [docs/operability.md](docs/operability.md): what each signal means for an operator, and what to alarm on
- [docs/design.md](docs/design.md): the design and its reasons

## Development

```sh
go vet ./...
go test ./...
go test -race -short ./...
GOBWORKER_AWS_ENDPOINT=http://localhost:4566 go test ./internal/dynamostore ./internal/sqsqueue
golangci-lint run
```

Integration tests create and delete their own table and queue at the endpoint. The design and its reasons are in [docs/design.md](docs/design.md).

## License

Apache-2.0
