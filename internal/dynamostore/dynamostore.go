// Package dynamostore keeps job items in one Amazon DynamoDB table, one item per job.
//
// The table has a string partition key "pk" and a string sort key "sk". Items are keyed
// "<partition>#JOB#<job ID>" and "JOB". Terminal items carry "expires_at" in epoch seconds for TTL.
// The driver calls GetItem, PutItem and UpdateItem, and Query on the index "failed" in Failed.
package dynamostore

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"iter"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/sasaron/gobworker/internal/job"
)

// API is the part of *dynamodb.Client the driver calls.
type API interface {
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	Query(context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

// Table is a job.Store on one DynamoDB table. It is safe for concurrent use.
type Table[M job.Message] struct {
	api       API
	name      string
	codec     job.ItemCodec[M]
	loc       *time.Location
	retention time.Duration
}

// New uses Location and Retention of opts.
func New[M job.Message](api API, table string, codec job.ItemCodec[M], opts job.Options) (*Table[M], error) {
	if api == nil || table == "" || codec == nil {
		return nil, errors.New("dynamostore: missing API, table name or codec")
	}
	opts, err := job.ResolveOptions(opts)
	if err != nil {
		return nil, err
	}
	return &Table[M]{api: api, name: table, codec: codec, loc: opts.Location, retention: opts.Retention}, nil
}

const (
	attrPK              = "pk"
	attrSK              = "sk"
	attrService         = "service"
	attrKind            = "kind"
	attrStatus          = "status"
	attrPayload         = "payload"
	attrCreatedAt       = "created_at"
	attrFinishedAt      = "finished_at"
	attrLeaseUntil      = "lease_until"
	attrAttempt         = "attempt"
	attrFailures        = "failures"
	attrReleasedAttempt = "released_attempt"
	attrFailureAttempt  = "failure_attempt"
	attrFailureReason   = "failure_reason"
	attrResult          = "result"
	attrTotal           = "total"
	attrSucceeded       = "succeeded"
	attrFailed          = "failed"
	attrExpiresAt       = "expires_at"
	// attrFailedIn is the service, on failed items only, so that the index holds nothing else.
	attrFailedIn = "failed_in"
	// attrTakeToken is random for each take. It is binary because decode gives unknown string
	// attributes to the codec, also in workers that don't know this one.
	attrTakeToken = "take_token"

	jobSK       = "JOB"
	jobInfix    = "#JOB#"
	failedIndex = "failed"
)

var reserved = map[string]bool{
	attrPK: true, attrSK: true, attrService: true, attrKind: true, attrStatus: true, attrPayload: true,
	attrCreatedAt: true, attrFinishedAt: true, attrLeaseUntil: true, attrAttempt: true, attrFailures: true,
	attrReleasedAttempt: true, attrFailureAttempt: true, attrFailureReason: true, attrResult: true,
	attrTotal: true, attrSucceeded: true, attrFailed: true, attrExpiresAt: true, attrFailedIn: true,
	attrTakeToken: true,
}

func pk(partition, jobID string) string { return partition + jobInfix + jobID }

func key(partition, jobID string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{attrPK: str(pk(partition, jobID)), attrSK: str(jobSK)}
}

// Conditions compare lease_until as strings, so every time has the same fixed offset and width.
const timeLayout = "2006-01-02T15:04:05.000000Z07:00"

func (t *Table[M]) formatTime(v time.Time) string { return v.In(t.loc).Format(timeLayout) }

func (t *Table[M]) expiresAt(from time.Time) types.AttributeValue {
	return num(from.Add(t.retention).Unix())
}

func newToken() types.AttributeValue {
	b := make([]byte, 16)
	_, _ = rand.Read(b) // It never returns an error.
	return &types.AttributeValueMemberB{Value: b}
}

// tookIt reports whether av was written by the take that sent token. Attempt counts too: a worker
// that doesn't know the token takes over without changing it.
func tookIt(av map[string]types.AttributeValue, token types.AttributeValue, attempt int) bool {
	got, ok := av[attrTakeToken].(*types.AttributeValueMemberB)
	want, sent := token.(*types.AttributeValueMemberB)
	if !ok || !sent || !bytes.Equal(got.Value, want.Value) {
		return false
	}
	n, err := intOf(av[attrAttempt])
	return err == nil && n == attempt
}

// Take creates a running item with a conditional put. The SDK sends a write again when its answer was
// lost, so an item that holds this take's token is this take.
func (t *Table[M]) Take(ctx context.Context, service string, m M, lease time.Duration, now time.Time) (job.Item[M], error) {
	ref := m.JobRef()
	if err := job.ValidateKey(ref.Partition, ref.ID); err != nil {
		return job.Item[M]{}, err
	}
	meta, payload, err := t.codec.Fields(m)
	if err != nil {
		return job.Item[M]{}, fmt.Errorf("dynamostore: can't encode the message: %w", err)
	}
	it := job.Item[M]{Message: m, Service: service, Status: job.StatusRunning, CreatedAt: now, LeaseUntil: now.Add(lease), Attempt: 1}
	av := key(ref.Partition, ref.ID)
	for k, v := range meta {
		if reserved[k] {
			return job.Item[M]{}, fmt.Errorf("%w: dynamostore: meta key %q is an item attribute", job.ErrInvalid, k)
		}
		av[k] = str(v)
	}
	av[attrService] = str(service)
	av[attrKind] = str(ref.Kind)
	av[attrStatus] = str(string(job.StatusRunning))
	av[attrCreatedAt] = str(t.formatTime(now))
	av[attrLeaseUntil] = str(t.formatTime(it.LeaseUntil))
	av[attrAttempt] = num(1)
	av[attrTakeToken] = newToken()
	av[attrFailures] = num(0)
	if payload != nil {
		av[attrPayload] = &types.AttributeValueMemberB{Value: payload}
	}
	if err := t.create(ctx, av); err != nil {
		return job.Item[M]{}, err
	}
	return it, nil
}

func (t *Table[M]) create(ctx context.Context, av map[string]types.AttributeValue) error {
	_, err := t.api.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                &t.name,
		Item:                     av,
		ConditionExpression:      new("attribute_not_exists(#pk)"),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK},

		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if ccf, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
		// A takeover by an earlier release that fails the job keeps the token and the attempt.
		ended := job.Status(stringOf(ccf.Item[attrStatus])).Terminal()
		if !ended && tookIt(ccf.Item, av[attrTakeToken], 1) {
			return nil
		}
		return job.ErrExists
	}
	if err != nil {
		return fmt.Errorf("dynamostore: can't write the job item: %w", err)
	}
	return nil
}

// Get reads strongly consistent: right after a failed conditional create, the item must be seen.
func (t *Table[M]) Get(ctx context.Context, partition, jobID string) (job.Item[M], error) {
	out, err := t.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      &t.name,
		Key:            key(partition, jobID),
		ConsistentRead: new(true),
	})
	if err != nil {
		return job.Item[M]{}, fmt.Errorf("dynamostore: can't read the job item: %w", err)
	}
	if len(out.Item) == 0 {
		return job.Item[M]{}, job.ErrNotFound
	}
	return t.decode(partition, jobID, out.Item)
}

// Retake conditions on failures too: a late Fail from the previous holder would otherwise shift the
// count under the same attempt. A finalizing item whose lease ran out goes back to running. A
// conflict with an item that holds this take's token is this take, as in Take.
func (t *Table[M]) Retake(ctx context.Context, seen job.Item[M], countFailure bool, maxErrors int, lease time.Duration, now time.Time) (job.Item[M], error) {
	failures, attempt, token := seen.Failures, seen.Attempt, newToken()
	if countFailure {
		failures++
	}
	in := &dynamodb.UpdateItemInput{
		ConditionExpression: new("#status IN (:running, :finalizing) AND #attempt = :seenAttempt AND #failures = :seen AND #lease < :now"),
		ExpressionAttributeNames: map[string]string{
			"#status":   attrStatus,
			"#attempt":  attrAttempt,
			"#failures": attrFailures,
			"#lease":    attrLeaseUntil,
			"#token":    attrTakeToken,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":     str(string(job.StatusRunning)),
			":finalizing":  str(string(job.StatusFinalizing)),
			":seenAttempt": num(int64(seen.Attempt)),
			":seen":        num(int64(seen.Failures)),
			":now":         str(t.formatTime(now)),
			":failures":    num(int64(failures)),
			":token":       token,
		},
		ReturnValues: types.ReturnValueAllNew,
	}
	if failures >= maxErrors {
		in.UpdateExpression = new("SET #token = :token, #failures = :failures, #status = :failed, #finished = :now, #expires = :expires, #failedIn = #service")
		in.ExpressionAttributeNames["#finished"] = attrFinishedAt
		in.ExpressionAttributeNames["#expires"] = attrExpiresAt
		in.ExpressionAttributeNames["#failedIn"] = attrFailedIn
		in.ExpressionAttributeNames["#service"] = attrService
		in.ExpressionAttributeValues[":failed"] = str(string(job.StatusFailed))
		in.ExpressionAttributeValues[":expires"] = t.expiresAt(now)
		if countFailure {
			in.UpdateExpression = new(*in.UpdateExpression + ", #reason = :reason")
			in.ExpressionAttributeNames["#reason"] = attrFailureReason
			in.ExpressionAttributeValues[":reason"] = str(job.LeaseExpiredReason)
		}
	} else {
		attempt++
		in.UpdateExpression = new("SET #token = :token, #failures = :failures, #attempt = :next, #lease = :leaseUntil, #status = :running")
		in.ExpressionAttributeValues[":next"] = num(int64(attempt))
		in.ExpressionAttributeValues[":leaseUntil"] = str(t.formatTime(now.Add(lease)))
	}
	c := job.ClaimOf(seen)
	out, err := t.update(ctx, c.Partition, c.JobID, in)
	if cerr, ok := errors.AsType[*conflictError](err); ok && tookIt(cerr.item, token, attempt) {
		out, err = cerr.item, nil
	}
	if err != nil {
		return job.Item[M]{}, err
	}
	return t.decode(c.Partition, c.JobID, out)
}

// CancelExpired ends a canceling item whose lease ran out.
func (t *Table[M]) CancelExpired(ctx context.Context, c job.Claim, now time.Time) error {
	_, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :canceled, #finished = :now, #expires = :expires"),
		ConditionExpression: new("#status = :canceling AND #attempt = :seenAttempt AND #lease < :now"),
		ExpressionAttributeNames: map[string]string{
			"#status":   attrStatus,
			"#attempt":  attrAttempt,
			"#lease":    attrLeaseUntil,
			"#finished": attrFinishedAt,
			"#expires":  attrExpiresAt,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":canceling":   str(string(job.StatusCanceling)),
			":canceled":    str(string(job.StatusCanceled)),
			":seenAttempt": num(int64(c.Attempt)),
			":now":         str(t.formatTime(now)),
			":expires":     t.expiresAt(now),
		},
	})
	return err
}

// Release ends the lease of an attempt stopped on the stop signal.
func (t *Table[M]) Release(ctx context.Context, c job.Claim, now time.Time) error {
	_, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #released = :attempt, #lease = :now"),
		ConditionExpression: new("#status IN (:running, :canceling, :finalizing) AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":   attrStatus,
			"#attempt":  attrAttempt,
			"#released": attrReleasedAttempt,
			"#lease":    attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(job.StatusRunning)),
			":canceling":  str(string(job.StatusCanceling)),
			":finalizing": str(string(job.StatusFinalizing)),
			":attempt":    num(int64(c.Attempt)),
			":now":        str(t.formatTime(now)),
		},
	})
	return err
}

// Fail counts in one update and fails in a second; a crash between them leaves the limit to the
// next Retake. A permanent failure fails in one update, except while canceling, where the loop
// ends the job as canceled. The SDK sends a write again when its answer was lost, so a conflict with
// this attempt's own failure is that failure.
func (t *Table[M]) Fail(ctx context.Context, c job.Claim, reason string, permanent bool, maxErrors int, now time.Time) (job.Item[M], error) {
	if permanent {
		it, err := t.failNow(ctx, c, reason, now)
		if cerr, ok := errors.AsType[*conflictError](err); !ok || cerr.status != job.StatusCanceling {
			return it, err
		}
	}
	out, err := t.updateFailure(ctx, c, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #failures = #failures + :one, #failureAttempt = :attempt, #reason = :reason, #lease = :now"),
		ConditionExpression: new("#status IN (:running, :canceling, :finalizing) AND #attempt = :attempt AND " + notFailedYet),
		ExpressionAttributeNames: map[string]string{
			"#status":         attrStatus,
			"#attempt":        attrAttempt,
			"#failures":       attrFailures,
			"#failureAttempt": attrFailureAttempt,
			"#reason":         attrFailureReason,
			"#lease":          attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(job.StatusRunning)),
			":canceling":  str(string(job.StatusCanceling)),
			":finalizing": str(string(job.StatusFinalizing)),
			":attempt":    num(int64(c.Attempt)),
			":one":        num(1),
			":reason":     str(reason),
			":now":        str(t.formatTime(now)),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil {
		return job.Item[M]{}, err
	}
	it, err := t.decode(c.Partition, c.JobID, out)
	if err != nil {
		return job.Item[M]{}, err
	}
	if it.Status == job.StatusCanceling || it.Status.Terminal() || it.Failures < maxErrors {
		return it, nil
	}
	out, err = t.updateFailure(ctx, c, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :failed, #finished = :now, #expires = :expires, #failedIn = #service"),
		ConditionExpression: new("#status IN (:running, :finalizing) AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":   attrStatus,
			"#attempt":  attrAttempt,
			"#finished": attrFinishedAt,
			"#expires":  attrExpiresAt,
			"#failedIn": attrFailedIn,
			"#service":  attrService,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(job.StatusRunning)),
			":finalizing": str(string(job.StatusFinalizing)),
			":failed":     str(string(job.StatusFailed)),
			":attempt":    num(int64(c.Attempt)),
			":now":        str(t.formatTime(now)),
			":expires":    t.expiresAt(now),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil {
		return job.Item[M]{}, err
	}
	return t.decode(c.Partition, c.JobID, out)
}

// notFailedYet keeps a write sent twice from counting twice.
const notFailedYet = "(attribute_not_exists(#failureAttempt) OR #failureAttempt <> :attempt)"

// updateFailure returns the item as it is when it already holds the failure of c's attempt.
func (t *Table[M]) updateFailure(ctx context.Context, c job.Claim, in *dynamodb.UpdateItemInput) (map[string]types.AttributeValue, error) {
	out, err := t.update(ctx, c.Partition, c.JobID, in)
	cerr, ok := errors.AsType[*conflictError](err)
	if !ok {
		return out, err
	}
	attempt, aerr := intOf(cerr.item[attrAttempt])
	failed, ferr := intOf(cerr.item[attrFailureAttempt])
	if aerr != nil || ferr != nil || attempt != c.Attempt || failed != c.Attempt {
		return nil, err
	}
	return cerr.item, nil
}

func (t *Table[M]) failNow(ctx context.Context, c job.Claim, reason string, now time.Time) (job.Item[M], error) {
	out, err := t.updateFailure(ctx, c, &dynamodb.UpdateItemInput{
		UpdateExpression: new("SET #failures = #failures + :one, #failureAttempt = :attempt, #reason = :reason, #lease = :now, " +
			"#status = :failed, #finished = :now, #expires = :expires, #failedIn = #service"),
		ConditionExpression: new("#status IN (:running, :finalizing) AND #attempt = :attempt AND " + notFailedYet),
		ExpressionAttributeNames: map[string]string{
			"#status":         attrStatus,
			"#attempt":        attrAttempt,
			"#failures":       attrFailures,
			"#failureAttempt": attrFailureAttempt,
			"#reason":         attrFailureReason,
			"#lease":          attrLeaseUntil,
			"#finished":       attrFinishedAt,
			"#expires":        attrExpiresAt,
			"#failedIn":       attrFailedIn,
			"#service":        attrService,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(job.StatusRunning)),
			":finalizing": str(string(job.StatusFinalizing)),
			":failed":     str(string(job.StatusFailed)),
			":attempt":    num(int64(c.Attempt)),
			":one":        num(1),
			":reason":     str(reason),
			":now":        str(t.formatTime(now)),
			":expires":    t.expiresAt(now),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil {
		return job.Item[M]{}, err
	}
	return t.decode(c.Partition, c.JobID, out)
}

// Checkpoint writes progress and extends the lease.
func (t *Table[M]) Checkpoint(ctx context.Context, c job.Claim, p job.Progress, lease time.Duration, now time.Time) (job.Status, error) {
	out, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #total = :total, #succeeded = :succeeded, #failed = :failed, #lease = :lease"),
		ConditionExpression: new("#status IN (:running, :canceling) AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":    attrStatus,
			"#attempt":   attrAttempt,
			"#lease":     attrLeaseUntil,
			"#total":     attrTotal,
			"#succeeded": attrSucceeded,
			"#failed":    attrFailed,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":   str(string(job.StatusRunning)),
			":canceling": str(string(job.StatusCanceling)),
			":attempt":   num(int64(c.Attempt)),
			":total":     num(int64(p.Total)),
			":succeeded": num(int64(p.Succeeded)),
			":failed":    num(int64(p.Failed)),
			":lease":     str(t.formatTime(now.Add(lease))),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil {
		return "", err
	}
	return job.Status(stringOf(out[attrStatus])), nil
}

// Finalize extends the lease too, so visibility keeps being extended while finalizing.
func (t *Table[M]) Finalize(ctx context.Context, c job.Claim, lease time.Duration, now time.Time) error {
	_, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :finalizing, #lease = :lease"),
		ConditionExpression: new("#status = :running AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":  attrStatus,
			"#attempt": attrAttempt,
			"#lease":   attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(job.StatusRunning)),
			":finalizing": str(string(job.StatusFinalizing)),
			":attempt":    num(int64(c.Attempt)),
			":lease":      str(t.formatTime(now.Add(lease))),
		},
	})
	return err
}

// Finish ends a finalizing item as succeeded.
func (t *Table[M]) Finish(ctx context.Context, c job.Claim, result string, now time.Time) error {
	_, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :st, #result = :result, #finished = :now, #expires = :expires"),
		ConditionExpression: new("#status = :finalizing AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":   attrStatus,
			"#attempt":  attrAttempt,
			"#result":   attrResult,
			"#finished": attrFinishedAt,
			"#expires":  attrExpiresAt,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":finalizing": str(string(job.StatusFinalizing)),
			":st":         str(string(job.StatusSucceeded)),
			":result":     str(result),
			":attempt":    num(int64(c.Attempt)),
			":now":        str(t.formatTime(now)),
			":expires":    t.expiresAt(now),
		},
	})
	return err
}

// MarkCanceled ends a canceling item as canceled.
func (t *Table[M]) MarkCanceled(ctx context.Context, c job.Claim, now time.Time) error {
	_, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :canceled, #finished = :now, #expires = :expires"),
		ConditionExpression: new("#status = :canceling AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":   attrStatus,
			"#attempt":  attrAttempt,
			"#finished": attrFinishedAt,
			"#expires":  attrExpiresAt,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":canceling": str(string(job.StatusCanceling)),
			":canceled":  str(string(job.StatusCanceled)),
			":attempt":   num(int64(c.Attempt)),
			":now":       str(t.formatTime(now)),
			":expires":   t.expiresAt(now),
		},
	})
	return err
}

// Cancel cancels a job. A job not taken yet gets a canceled item, so a later take fails with
// ErrExists. A running job becomes canceling and its handler or the next receive ends it. Other
// statuses are returned as they are.
func (t *Table[M]) Cancel(ctx context.Context, partition, jobID string, now time.Time) (job.Status, error) {
	if err := job.ValidateKey(partition, jobID); err != nil {
		return "", err
	}
	av := key(partition, jobID)
	av[attrStatus] = str(string(job.StatusCanceled))
	av[attrCreatedAt] = str(t.formatTime(now))
	av[attrFinishedAt] = str(t.formatTime(now))
	av[attrAttempt] = num(0)
	av[attrFailures] = num(0)
	av[attrExpiresAt] = t.expiresAt(now)
	err := t.create(ctx, av)
	switch {
	case err == nil:
		return job.StatusCanceled, nil
	case !errors.Is(err, job.ErrExists):
		return "", err
	}
	_, err = t.update(ctx, partition, jobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :canceling"),
		ConditionExpression: new("#status = :running"),
		ExpressionAttributeNames: map[string]string{
			"#status": attrStatus,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":   str(string(job.StatusRunning)),
			":canceling": str(string(job.StatusCanceling)),
		},
	})
	if err == nil {
		return job.StatusCanceling, nil
	}
	if c, ok := errors.AsType[*conflictError](err); ok {
		return c.status, nil
	}
	return "", err
}

// Failed yields the jobs service took that failed at or after since, newest first.
func (t *Table[M]) Failed(ctx context.Context, service string, since time.Time) iter.Seq2[job.Item[M], error] {
	return func(yield func(job.Item[M], error) bool) {
		var start map[string]types.AttributeValue
		for {
			out, err := t.failedKeys(ctx, service, since, start)
			if err != nil {
				yield(job.Item[M]{}, fmt.Errorf("dynamostore: can't list the failed jobs: %w", err))
				return
			}
			for _, row := range out.Items {
				it, ok, err := t.failedItem(ctx, row)
				if !ok {
					continue
				}
				if !yield(it, err) || err != nil {
					return
				}
			}
			if start = out.LastEvaluatedKey; len(start) == 0 {
				return
			}
		}
	}
}

// failedKeys reads one page of the index, which holds keys only.
func (t *Table[M]) failedKeys(ctx context.Context, service string, since time.Time, start map[string]types.AttributeValue) (*dynamodb.QueryOutput, error) {
	return t.api.Query(ctx, &dynamodb.QueryInput{
		TableName:                 &t.name,
		IndexName:                 new(failedIndex),
		KeyConditionExpression:    new("#failedIn = :service AND #finished >= :since"),
		ExpressionAttributeNames:  map[string]string{"#failedIn": attrFailedIn, "#finished": attrFinishedAt},
		ExpressionAttributeValues: map[string]types.AttributeValue{":service": str(service), ":since": str(t.formatTime(since))},
		ScanIndexForward:          new(false),
		ExclusiveStartKey:         start,
	})
}

// failedItem reads the item of an index row. ok is false for a row to skip: the index trails the
// table, so the item may be gone or no longer failed.
func (t *Table[M]) failedItem(ctx context.Context, row map[string]types.AttributeValue) (it job.Item[M], ok bool, err error) {
	// A partition may contain the infix; a job ID has no '#'.
	key := stringOf(row[attrPK])
	i := strings.LastIndex(key, jobInfix)
	if i < 0 {
		return job.Item[M]{}, false, nil
	}
	it, err = t.Get(ctx, key[:i], key[i+len(jobInfix):])
	if errors.Is(err, job.ErrNotFound) || err == nil && it.Status != job.StatusFailed {
		return job.Item[M]{}, false, nil
	}
	return it, true, err
}

type conflictError struct {
	status job.Status
	item   map[string]types.AttributeValue
}

func (c *conflictError) Error() string {
	return fmt.Sprintf("%v: %s", job.ErrConflict, c.status)
}
func (c *conflictError) Is(target error) bool { return target == job.ErrConflict }

// update conditions on the item existing through the status check, since UpdateItem would create it.
func (t *Table[M]) update(ctx context.Context, partition, jobID string, in *dynamodb.UpdateItemInput) (map[string]types.AttributeValue, error) {
	in.TableName = &t.name
	in.Key = key(partition, jobID)
	in.ReturnValuesOnConditionCheckFailure = types.ReturnValuesOnConditionCheckFailureAllOld
	out, err := t.api.UpdateItem(ctx, in)
	if ccf, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
		if len(ccf.Item) == 0 {
			return nil, job.ErrNotFound
		}
		return nil, &conflictError{status: job.Status(stringOf(ccf.Item[attrStatus])), item: ccf.Item}
	}
	if err != nil {
		return nil, fmt.Errorf("dynamostore: can't update the job item: %w", err)
	}
	return out.Attributes, nil
}

func (t *Table[M]) decode(partition, jobID string, av map[string]types.AttributeValue) (job.Item[M], error) {
	var meta map[string]string
	var payload []byte
	for k, v := range av {
		if s, ok := v.(*types.AttributeValueMemberS); ok && !reserved[k] {
			if meta == nil {
				meta = map[string]string{}
			}
			meta[k] = s.Value
		}
	}
	if b, ok := av[attrPayload].(*types.AttributeValueMemberB); ok {
		payload = b.Value
	}
	m, err := t.codec.Restore(job.Ref{Partition: partition, ID: jobID, Kind: stringOf(av[attrKind])}, meta, payload)
	if err != nil {
		return job.Item[M]{}, fmt.Errorf("dynamostore: can't restore the message: %w", err)
	}
	it := job.Item[M]{
		Message:       m,
		Service:       stringOf(av[attrService]),
		Status:        job.Status(stringOf(av[attrStatus])),
		FailureReason: stringOf(av[attrFailureReason]),
		Result:        stringOf(av[attrResult]),
	}
	for _, tf := range []struct {
		name string
		dst  *time.Time
	}{
		{attrCreatedAt, &it.CreatedAt},
		{attrFinishedAt, &it.FinishedAt},
		{attrLeaseUntil, &it.LeaseUntil},
	} {
		if *tf.dst, err = timeOf(av[tf.name]); err != nil {
			return job.Item[M]{}, fmt.Errorf("dynamostore: can't read %s: %w", tf.name, err)
		}
	}
	for _, nf := range []struct {
		name string
		dst  *int
	}{
		{attrAttempt, &it.Attempt},
		{attrFailures, &it.Failures},
		{attrReleasedAttempt, &it.ReleasedAttempt},
		{attrFailureAttempt, &it.FailureAttempt},
		{attrTotal, &it.Progress.Total},
		{attrSucceeded, &it.Progress.Succeeded},
		{attrFailed, &it.Progress.Failed},
	} {
		if *nf.dst, err = intOf(av[nf.name]); err != nil {
			return job.Item[M]{}, fmt.Errorf("dynamostore: can't read %s: %w", nf.name, err)
		}
	}
	return it, nil
}

func str(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

func num(v int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(v, 10)}
}

func stringOf(v types.AttributeValue) string {
	if s, ok := v.(*types.AttributeValueMemberS); ok {
		return s.Value
	}
	return ""
}

func timeOf(v types.AttributeValue) (time.Time, error) {
	s := stringOf(v)
	if s == "" {
		return time.Time{}, nil
	}
	return time.Parse(timeLayout, s)
}

func intOf(v types.AttributeValue) (int, error) {
	n, ok := v.(*types.AttributeValueMemberN)
	if !ok {
		return 0, nil
	}
	return strconv.Atoi(n.Value)
}
