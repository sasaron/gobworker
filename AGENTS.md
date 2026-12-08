# gobworker

Go library for long-running jobs and event handlers on a message queue, with job items in a key-value store. Drivers: Amazon SQS, Amazon DynamoDB, Amazon ECS Task Protection, and in-memory ones for tests.

## Rules

- Code lives under `internal/`; `pkg/` is what callers import. The module root has no package.
- `internal/worker` imports only the standard library and external modules other than AWS.
- `internal/<driver>` (`dynamostore`, `sqsqueue`, `ecsprotect`, `memqueue`, `memstore`) imports only `internal/worker`, the standard library and external modules. Never another driver.
- `internal/storetest` and `internal/queuetest` import only `internal/worker`, the standard library and external modules. Only driver tests import them.
- `pkg/gobworker` imports only `internal/worker` and the standard library.
- `pkg/<driver>` imports only `internal/<driver>` of the same name, `pkg/gobworker`, the standard library and external modules. Tests under `pkg/` may also import other `pkg/` packages.
- Nothing under `internal/` imports `pkg/`.
- depguard checks the import rules above from `.golangci.yaml`. Change both together.
- Lint also rejects a branch in a non-test function under `pkg/`, a test file outside the `_test` package other than `export_test.go`, and `time.Sleep` anywhere.
- `pkg/` holds only type aliases, constants, variables and functions that call `internal/` in one statement: no logic. Export there only what callers need, plus the types that appear in those declarations.
- An alias exposes every exported method and field of its type, so methods callers don't need stay unexported in `internal/`. Drivers reach such behavior through package functions of `internal/worker` that `pkg/` does not forward.
- `internal/worker` and `pkg/gobworker` do not import AWS modules. Queue limits (delay, visibility, receive wait, receives) and protection limits come from the drivers through `Queue.Limits` and `Protector.Limits`, not from constants in `internal/worker`.
- What users and their dashboards read is fixed by tests with literal values: DynamoDB attribute names and time strings, telemetry names and values, log keys. Changing one is a breaking change. The names `Options.Semconv` adds follow the release of the OpenTelemetry semantic conventions the README names; moving to a newer release changes them and goes in the release notes.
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
