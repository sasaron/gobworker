# gobworker

Go library for long-running jobs and event handlers on a message queue, with job items in a key-value store. Drivers: Amazon SQS, Amazon DynamoDB, Amazon ECS Task Protection, and in-memory ones for tests. An optional package, `cloudevent`, writes and reads CloudEvents bodies.

## Rules

- Code lives under `internal/`; `pkg/` is what callers import. The module root has no package.
- `internal/job` holds the contracts that the loop, the drivers and the applications share. `internal/telemetry` holds the names of metrics and attributes. Both import only the standard library and external modules other than AWS.
- `internal/registry` holds what a service registers and which queue handles it. It imports only `internal/job`, the standard library and external modules other than AWS.
- `internal/worker` holds the loop. It imports only `internal/job`, `internal/registry`, `internal/telemetry`, the standard library and external modules other than AWS. Its tests may also import `memqueue` and `memstore`.
- `internal/<driver>` (`dynamostore`, `sqsqueue`, `ecsprotect`, `memqueue`, `memstore`) imports only `internal/job`, the standard library and external modules. Never another driver.
- `internal/storetest` and `internal/queuetest` import only `internal/job`, the standard library and external modules. Only driver tests import them.
- `internal/cloudevent` imports only `internal/job` and the standard library. It is not a driver, and nothing else under `internal/` imports it.
- `pkg/gobworker` imports only `internal/job`, `internal/registry`, `internal/worker` and the standard library.
- `pkg/<driver>` imports only `internal/<driver>` of the same name, `pkg/gobworker`, the standard library and external modules. Tests under `pkg/` may also import other `pkg/` packages.
- `pkg/cloudevent` imports only `internal/cloudevent`, `pkg/gobworker` and the standard library. Its tests may also import other `pkg/` packages.
- Nothing under `internal/` imports `pkg/`.
- `lint/declscope` is a module of its own that wraps a linter for `.custom-gcl.yml`, so its dependencies stay out of the library's `go.mod`.
- depguard checks the import rules above from `.golangci.yaml`. Change both together.
- `pkg/` holds only type aliases, constants, variables and functions that call `internal/` in one statement: no logic. Export there only what callers need, plus the types that appear in those declarations.
- An alias exposes every exported method and field of its type, so methods callers don't need stay unexported in `internal/`. Other internal packages reach such behavior through package functions of `internal/job` and `internal/registry` that `pkg/` does not forward.
- The four core packages (`job`, `registry`, `telemetry`, `worker`), `pkg/gobworker` and the drivers know no message format. CloudEvents stays in `cloudevent`. `EventKey` asks an event value only for its source and ID through `Identified`; the library stores no key and checks none.
- The core packages and `pkg/gobworker` do not import AWS modules. Queue limits (delay, visibility, receive wait, receives) and protection limits come from the drivers through `Queue.Limits` and `Protector.Limits`, not from constants in the core packages.
- What users and their dashboards read is fixed by tests with literal values: DynamoDB attribute names and time strings, telemetry names and values, log keys, the key `EventKey` returns and the body `cloudevent.Encode` writes. Changing one is a breaking change. The names `Options.Semconv` adds follow the release of the OpenTelemetry semantic conventions `docs/configuration.md` names; moving to a newer release changes them and goes in the release notes.
- Tests follow https://github.com/mavka-ai/unit-tests-skills: one behavior per test, names `TestUnit_Condition_Outcome`, literal expected values, public API first.
- Tests wait for a call a fake sees, not for a duration. Where only time passing shows the behavior, they wait on the clock of `testing/synctest`; no test sleeps for real. No tests that race goroutines against each other.
- Integration tests against DynamoDB and SQS skip unless `GOBWORKER_AWS_ENDPOINT` is set.
- An unexported declaration is used only in the file that declares it. Mark one that other files of the package need with `//declscope:shared`, after checking that moving the code does not remove the need. declscope reports both a missing mark and one that nothing needs.
- Package names are short lowercase nouns. Identifiers do not repeat the package name.
- Code, comments, errors and logs are in English. Comments only say why, in one line, when the code can't.

## Commands

```sh
go vet ./...
go test ./...
go test -race -short ./...
golangci-lint custom # builds ./custom-gcl with the plugins of .custom-gcl.yml
./custom-gcl run
```
