# Jobs

## Sending jobs

Write the body with `Codec.Encode`. Then send the body on the queue that handles the job's kind, or through your own outbox:

```go
body, err := codec{}.Encode("reports", Job{Tenant: "t-1", ID: "import-42", Kind: "import", Payload: p})
if err != nil {
	return err
}
return queue.Send(ctx, body, 0)
```

The library removes duplicates by job ID. A second request with the same ID finds the item of the first request and is dropped. This holds for as long as the item exists: until the job ends, and for `Retention` after that.

## Canceling jobs

`dynamostore.Table.Cancel` cancels a job by its key. What happens depends on the status of the job:

- A job that no worker has taken yet gets a `canceled` item, so the job's message is dropped when it arrives
- A running job becomes `canceling`. `Task.Step` then ends the job as `canceled` and reports this to the handler, and the handler returns. A handler that uses `Task.Checkpoint` sees `canceling` and calls `Task.MarkCanceled`
- A `canceling` job whose lease runs out ends as `canceled` on the next receive
- A job in any other status is not changed, and `Cancel` returns that status

```go
status, err := store.Cancel(ctx, "t-1", "import-42", time.Now())
```

## Listing failed jobs

`dynamostore.Table.Failed` lists the jobs that a service took and that failed at or after a given time. It yields the newest job first. `Failed` needs the index described under [dynamostore](deployment.md#dynamostore).

```go
for it, err := range store.Failed(ctx, "reports", time.Now().Add(-24*time.Hour)) {
	if err != nil {
		return err
	}
	fmt.Println(it.Message.ID, it.FinishedAt, it.FailureReason)
}
```

- A job that failed before the driver wrote `failed_in` is not listed
- A job that was rerun stays listed, under its own ID
- An item past `expires_at` can still appear until DynamoDB deletes it
