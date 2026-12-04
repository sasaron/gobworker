# gobworker

Go library for long-running jobs and event handlers on a message queue, with job items in a key-value store. Drivers: Amazon SQS, Amazon DynamoDB, Amazon ECS Task Protection, and in-memory ones for tests.

## Rules

- Subpackages import only the root `gobworker` package, the standard library and external modules. Never a sibling package.
- The root package does not import AWS modules. Queue limits (delay, visibility, receive wait) and protection limits come from the drivers through `Queue.Limits` and `Protector.Limits`, not from constants in the root package.
- What users and their dashboards read is fixed by tests with literal values: DynamoDB attribute names and time strings, telemetry names and values, log keys. Changing one is a breaking change.
- Tests follow https://github.com/mavka-ai/unit-tests-skills: one behavior per test, names `TestUnit_Condition_Outcome`, literal expected values, public API first.
- Tests do not call `time.Sleep`. Use `testing/synctest` or a fake clock. No tests that race goroutines against each other.
- Integration tests against DynamoDB and SQS skip unless `GOBWORKER_AWS_ENDPOINT` is set.
- Package names are short lowercase nouns. Identifiers do not repeat the package name.
- Code, comments, errors and logs are in English. Comments only say why, in one line, when the code can't.

## Commands

```sh
go vet ./...
go test ./...
go test -race -short ./...
golangci-lint run
```
