# Durable Workflows

A small Go engine for distributed workers sharing PostgreSQL. Kill a worker after it claims a step. Another worker can pick it up after the lease expires. When the old worker returns, its late result cannot overwrite the replacement.

[Queue implementation](queue.go) · [Integration tests](queue_test.go) · [Failure analysis](https://github.com/Jehmni/architecture-handbook/blob/main/recovery.md)

## Run a workflow

Use the Go version in [go.mod](go.mod) and an empty PostgreSQL 18 database that you control. Set `WORKFLOW_DB` to its connection URI in each terminal. The integration tests create and remove isolated test schemas.

```sh
go test -count=1 -v ./...
go build -o workflow .
./workflow init
./workflow enqueue batch-42 "hello"
./workflow worker
```

Start a second worker in another terminal. Run `./workflow status batch-42` to inspect the result. Step zero validates the input and step one calculates SHA-256. An empty input exercises retries and ends in the `dead` state. Set `WORKFLOW_TRACE=1` to emit OpenTelemetry spans to stdout without logging job payloads.

## State transitions

| Event | Guard | Commit |
| --- | --- | --- |
| Submit | Unique ID | Queue job or return the same job for matching input |
| Claim | Due and available | Lock with `SKIP LOCKED`, increment epoch and set deadline |
| Validate | Current lease | Advance to step one, reset step attempts |
| Finish | Current lease | Store digest and mark done in the same write |
| Handler failure | Below three attempts | Retry after one or two seconds |
| Worker crash | Expired lease | Reclaim work or move an exhausted job to dead letters |

PostgreSQL supplies the clock. A worker holds a row lock only while claiming, so a slow handler does not occupy a transaction. The epoch increases on every claim, including retries of the same step. Completion checks the epoch **and** expiry. Reusing an ID with different input fails even after completion.

## Evidence and trade-offs

The contention test runs eight workers against 48 two-step jobs. It checks that every row finishes with exactly two claims and a stored digest. The recovery test advances the deadline directly in a disposable schema so it can verify the stale completion path without sleeping.

```sh
go test -count=1 -run TestContention -bench Workflow -benchtime=100x .
```

One local Windows amd64 run on PostgreSQL 18 and Go 1.27.5 took **2.42 ms per workflow** across 100 serial iterations, including enqueue, both claims and both completions. This single-machine microbenchmark includes database round trips. It does not establish sustained throughput under load. Without `WORKFLOW_DB`, database tests and benchmarks skip.

The sample handlers are deterministic. A lease cannot prevent an external API from receiving a request twice. For an external effect, persist an outbox event with the state change and use a stable downstream idempotency key per job and step. The sample intentionally has no automatic redrive, heartbeat or arbitrary workflow graph. The 30-second lease suits short jobs. Longer operations need renewal and cancellation.

[Engineering profile](https://github.com/Jehmni)
