# Jobs

## Sending jobs

Write the body with `Codec.Encode` and send it on the queue that handles the kind, or through your own outbox:

```go
body, err := codec{}.Encode("reports", Job{Tenant: "t-1", ID: "import-42", Kind: "import", Payload: p})
if err != nil {
	return err
}
return queue.Send(ctx, body, 0)
```

The job ID is the unit of deduplication: a second request with the same ID finds the item and is dropped. This holds while the item exists, until the job ends and for `Retention` after.

## Canceling jobs

`dynamostore.Table.Cancel` cancels by key. A job not taken yet gets a `canceled` item, so its message is dropped when it arrives. A running job becomes `canceling`: `Task.Step` then ends it as `canceled` and reports it to the handler, which returns; a handler that uses `Task.Checkpoint` sees `canceling` and calls `Task.MarkCanceled`. A canceling job whose lease runs out ends as `canceled` on the next receive. Other statuses are returned unchanged.

```go
status, err := store.Cancel(ctx, "t-1", "import-42", time.Now())
```

## Listing failed jobs

`dynamostore.Table.Failed` yields the jobs a service took that failed at or after a time, newest first. It needs the index described under [dynamostore](deployment.md#dynamostore).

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
