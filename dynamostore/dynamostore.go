// Package dynamostore keeps job items in one Amazon DynamoDB table, one item per job.
//
// The table has a string partition key "pk" and a string sort key "sk". Items are keyed
// "<partition>#JOB#<job ID>" and "JOB". Terminal items carry "expires_at" in epoch seconds for TTL.
// The driver calls GetItem, PutItem and UpdateItem.
package dynamostore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/sasaron/gobworker"
)

// API is the part of *dynamodb.Client the driver calls.
type API interface {
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

// Table is a gobworker.Store on one DynamoDB table. It is safe for concurrent use.
type Table[M gobworker.Message] struct {
	api       API
	name      string
	codec     gobworker.ItemCodec[M]
	loc       *time.Location
	retention time.Duration
}

// New uses Location and Retention of opts.
func New[M gobworker.Message](api API, table string, codec gobworker.ItemCodec[M], opts gobworker.Options) (*Table[M], error) {
	if api == nil || table == "" || codec == nil {
		return nil, errors.New("dynamostore: missing API, table name or codec")
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	opts = opts.WithDefaults()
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

	jobSK = "JOB"
)

var reserved = map[string]bool{
	attrPK: true, attrSK: true, attrService: true, attrKind: true, attrStatus: true, attrPayload: true,
	attrCreatedAt: true, attrFinishedAt: true, attrLeaseUntil: true, attrAttempt: true, attrFailures: true,
	attrReleasedAttempt: true, attrFailureAttempt: true, attrFailureReason: true, attrResult: true,
	attrTotal: true, attrSucceeded: true, attrFailed: true, attrExpiresAt: true,
}

func pk(partition, jobID string) string { return partition + "#JOB#" + jobID }

func key(partition, jobID string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{attrPK: str(pk(partition, jobID)), attrSK: str(jobSK)}
}

// Conditions compare lease_until as strings, so every time has the same fixed offset and width.
const timeLayout = "2006-01-02T15:04:05.000000Z07:00"

func (t *Table[M]) formatTime(v time.Time) string { return v.In(t.loc).Format(timeLayout) }

func (t *Table[M]) expiresAt(from time.Time) types.AttributeValue {
	return num(from.Add(t.retention).Unix())
}

// Take creates a running item with a conditional put.
func (t *Table[M]) Take(ctx context.Context, service string, m M, lease time.Duration, now time.Time) (gobworker.Item[M], error) {
	ref := m.JobRef()
	if err := gobworker.ValidateKey(ref.Partition, ref.ID); err != nil {
		return gobworker.Item[M]{}, err
	}
	f, err := t.codec.Fields(m)
	if err != nil {
		return gobworker.Item[M]{}, fmt.Errorf("dynamostore: can't encode the message: %w", err)
	}
	it := gobworker.Item[M]{Message: m, Service: service, Status: gobworker.StatusRunning, CreatedAt: now, LeaseUntil: now.Add(lease), Attempt: 1}
	av := key(ref.Partition, ref.ID)
	for k, v := range f.Meta {
		if reserved[k] {
			return gobworker.Item[M]{}, fmt.Errorf("%w: dynamostore: meta key %q is an item attribute", gobworker.ErrInvalid, k)
		}
		av[k] = str(v)
	}
	av[attrService] = str(service)
	av[attrKind] = str(ref.Kind)
	av[attrStatus] = str(string(gobworker.StatusRunning))
	av[attrCreatedAt] = str(t.formatTime(now))
	av[attrLeaseUntil] = str(t.formatTime(it.LeaseUntil))
	av[attrAttempt] = num(1)
	av[attrFailures] = num(0)
	if f.Payload != nil {
		av[attrPayload] = &types.AttributeValueMemberB{Value: f.Payload}
	}
	if err := t.create(ctx, av); err != nil {
		return gobworker.Item[M]{}, err
	}
	return it, nil
}

func (t *Table[M]) create(ctx context.Context, av map[string]types.AttributeValue) error {
	_, err := t.api.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                &t.name,
		Item:                     av,
		ConditionExpression:      new("attribute_not_exists(#pk)"),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK},
	})
	if _, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
		return gobworker.ErrExists
	}
	if err != nil {
		return fmt.Errorf("dynamostore: can't write the job item: %w", err)
	}
	return nil
}

// Get reads strongly consistent: right after a failed conditional create, the item must be seen.
func (t *Table[M]) Get(ctx context.Context, partition, jobID string) (gobworker.Item[M], error) {
	out, err := t.api.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      &t.name,
		Key:            key(partition, jobID),
		ConsistentRead: new(true),
	})
	if err != nil {
		return gobworker.Item[M]{}, fmt.Errorf("dynamostore: can't read the job item: %w", err)
	}
	if len(out.Item) == 0 {
		return gobworker.Item[M]{}, gobworker.ErrNotFound
	}
	return t.decode(partition, jobID, out.Item)
}

// Retake conditions on failures too: a late Fail from the previous holder would otherwise shift the
// count under the same attempt. A finalizing item whose lease ran out goes back to running.
func (t *Table[M]) Retake(ctx context.Context, seen gobworker.Item[M], countFailure bool, maxErrors int, lease time.Duration, now time.Time) (gobworker.Item[M], error) {
	failures := seen.Failures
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
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":     str(string(gobworker.StatusRunning)),
			":finalizing":  str(string(gobworker.StatusFinalizing)),
			":seenAttempt": num(int64(seen.Attempt)),
			":seen":        num(int64(seen.Failures)),
			":now":         str(t.formatTime(now)),
			":failures":    num(int64(failures)),
		},
		ReturnValues: types.ReturnValueAllNew,
	}
	if failures >= maxErrors {
		in.UpdateExpression = new("SET #failures = :failures, #status = :failed, #finished = :now, #expires = :expires")
		in.ExpressionAttributeNames["#finished"] = attrFinishedAt
		in.ExpressionAttributeNames["#expires"] = attrExpiresAt
		in.ExpressionAttributeValues[":failed"] = str(string(gobworker.StatusFailed))
		in.ExpressionAttributeValues[":expires"] = t.expiresAt(now)
	} else {
		in.UpdateExpression = new("SET #failures = :failures, #attempt = :next, #lease = :leaseUntil, #status = :running")
		in.ExpressionAttributeValues[":next"] = num(int64(seen.Attempt + 1))
		in.ExpressionAttributeValues[":leaseUntil"] = str(t.formatTime(now.Add(lease)))
	}
	c := seen.Claim()
	out, err := t.update(ctx, c.Partition, c.JobID, in)
	if err != nil {
		return gobworker.Item[M]{}, err
	}
	return t.decode(c.Partition, c.JobID, out)
}

// CancelExpired ends a canceling item whose lease ran out.
func (t *Table[M]) CancelExpired(ctx context.Context, c gobworker.Claim, now time.Time) error {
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
			":canceling":   str(string(gobworker.StatusCanceling)),
			":canceled":    str(string(gobworker.StatusCanceled)),
			":seenAttempt": num(int64(c.Attempt)),
			":now":         str(t.formatTime(now)),
			":expires":     t.expiresAt(now),
		},
	})
	return err
}

// Release ends the lease of an attempt stopped on the stop signal.
func (t *Table[M]) Release(ctx context.Context, c gobworker.Claim, now time.Time) error {
	_, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #released = :attempt, #lease = :now"),
		ConditionExpression: new("#status IN (:running, :canceling) AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":   attrStatus,
			"#attempt":  attrAttempt,
			"#released": attrReleasedAttempt,
			"#lease":    attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":   str(string(gobworker.StatusRunning)),
			":canceling": str(string(gobworker.StatusCanceling)),
			":attempt":   num(int64(c.Attempt)),
			":now":       str(t.formatTime(now)),
		},
	})
	return err
}

// Fail counts in one update and fails in a second; a crash between them leaves the limit to the
// next Retake. A permanent failure fails in one update, except while canceling, where the loop
// ends the job as canceled.
func (t *Table[M]) Fail(ctx context.Context, c gobworker.Claim, reason string, permanent bool, maxErrors int, now time.Time) (gobworker.Item[M], error) {
	if permanent {
		it, err := t.failNow(ctx, c, reason, now)
		if cerr, ok := errors.AsType[*conflictError](err); !ok || cerr.status != gobworker.StatusCanceling {
			return it, err
		}
	}
	out, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #failures = #failures + :one, #failureAttempt = :attempt, #reason = :reason, #lease = :now"),
		ConditionExpression: new("#status IN (:running, :canceling, :finalizing) AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":         attrStatus,
			"#attempt":        attrAttempt,
			"#failures":       attrFailures,
			"#failureAttempt": attrFailureAttempt,
			"#reason":         attrFailureReason,
			"#lease":          attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(gobworker.StatusRunning)),
			":canceling":  str(string(gobworker.StatusCanceling)),
			":finalizing": str(string(gobworker.StatusFinalizing)),
			":attempt":    num(int64(c.Attempt)),
			":one":        num(1),
			":reason":     str(reason),
			":now":        str(t.formatTime(now)),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil {
		return gobworker.Item[M]{}, err
	}
	it, err := t.decode(c.Partition, c.JobID, out)
	if err != nil {
		return gobworker.Item[M]{}, err
	}
	if it.Status == gobworker.StatusCanceling || it.Failures < maxErrors {
		return it, nil
	}
	out, err = t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :failed, #finished = :now, #expires = :expires"),
		ConditionExpression: new("#status IN (:running, :finalizing) AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":   attrStatus,
			"#attempt":  attrAttempt,
			"#finished": attrFinishedAt,
			"#expires":  attrExpiresAt,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(gobworker.StatusRunning)),
			":finalizing": str(string(gobworker.StatusFinalizing)),
			":failed":     str(string(gobworker.StatusFailed)),
			":attempt":    num(int64(c.Attempt)),
			":now":        str(t.formatTime(now)),
			":expires":    t.expiresAt(now),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil {
		return gobworker.Item[M]{}, err
	}
	return t.decode(c.Partition, c.JobID, out)
}

func (t *Table[M]) failNow(ctx context.Context, c gobworker.Claim, reason string, now time.Time) (gobworker.Item[M], error) {
	out, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression: new("SET #failures = #failures + :one, #failureAttempt = :attempt, #reason = :reason, #lease = :now, " +
			"#status = :failed, #finished = :now, #expires = :expires"),
		ConditionExpression: new("#status IN (:running, :finalizing) AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":         attrStatus,
			"#attempt":        attrAttempt,
			"#failures":       attrFailures,
			"#failureAttempt": attrFailureAttempt,
			"#reason":         attrFailureReason,
			"#lease":          attrLeaseUntil,
			"#finished":       attrFinishedAt,
			"#expires":        attrExpiresAt,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(gobworker.StatusRunning)),
			":finalizing": str(string(gobworker.StatusFinalizing)),
			":failed":     str(string(gobworker.StatusFailed)),
			":attempt":    num(int64(c.Attempt)),
			":one":        num(1),
			":reason":     str(reason),
			":now":        str(t.formatTime(now)),
			":expires":    t.expiresAt(now),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil {
		return gobworker.Item[M]{}, err
	}
	return t.decode(c.Partition, c.JobID, out)
}

// Checkpoint writes progress and extends the lease.
func (t *Table[M]) Checkpoint(ctx context.Context, c gobworker.Claim, p gobworker.Progress, lease time.Duration, now time.Time) (gobworker.Status, error) {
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
			":running":   str(string(gobworker.StatusRunning)),
			":canceling": str(string(gobworker.StatusCanceling)),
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
	return gobworker.Status(stringOf(out[attrStatus])), nil
}

// Finalize extends the lease too, so visibility keeps being extended while finalizing.
func (t *Table[M]) Finalize(ctx context.Context, c gobworker.Claim, lease time.Duration, now time.Time) error {
	_, err := t.update(ctx, c.Partition, c.JobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :finalizing, #lease = :lease"),
		ConditionExpression: new("#status = :running AND #attempt = :attempt"),
		ExpressionAttributeNames: map[string]string{
			"#status":  attrStatus,
			"#attempt": attrAttempt,
			"#lease":   attrLeaseUntil,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":    str(string(gobworker.StatusRunning)),
			":finalizing": str(string(gobworker.StatusFinalizing)),
			":attempt":    num(int64(c.Attempt)),
			":lease":      str(t.formatTime(now.Add(lease))),
		},
	})
	return err
}

// Finish ends a finalizing item as succeeded.
func (t *Table[M]) Finish(ctx context.Context, c gobworker.Claim, result string, now time.Time) error {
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
			":finalizing": str(string(gobworker.StatusFinalizing)),
			":st":         str(string(gobworker.StatusSucceeded)),
			":result":     str(result),
			":attempt":    num(int64(c.Attempt)),
			":now":        str(t.formatTime(now)),
			":expires":    t.expiresAt(now),
		},
	})
	return err
}

// MarkCanceled ends a canceling item as canceled.
func (t *Table[M]) MarkCanceled(ctx context.Context, c gobworker.Claim, now time.Time) error {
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
			":canceling": str(string(gobworker.StatusCanceling)),
			":canceled":  str(string(gobworker.StatusCanceled)),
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
func (t *Table[M]) Cancel(ctx context.Context, partition, jobID string, now time.Time) (gobworker.Status, error) {
	if err := gobworker.ValidateKey(partition, jobID); err != nil {
		return "", err
	}
	av := key(partition, jobID)
	av[attrStatus] = str(string(gobworker.StatusCanceled))
	av[attrCreatedAt] = str(t.formatTime(now))
	av[attrFinishedAt] = str(t.formatTime(now))
	av[attrAttempt] = num(0)
	av[attrFailures] = num(0)
	av[attrExpiresAt] = t.expiresAt(now)
	err := t.create(ctx, av)
	switch {
	case err == nil:
		return gobworker.StatusCanceled, nil
	case !errors.Is(err, gobworker.ErrExists):
		return "", err
	}
	_, err = t.update(ctx, partition, jobID, &dynamodb.UpdateItemInput{
		UpdateExpression:    new("SET #status = :canceling"),
		ConditionExpression: new("#status = :running"),
		ExpressionAttributeNames: map[string]string{
			"#status": attrStatus,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":running":   str(string(gobworker.StatusRunning)),
			":canceling": str(string(gobworker.StatusCanceling)),
		},
	})
	if err == nil {
		return gobworker.StatusCanceling, nil
	}
	if c, ok := errors.AsType[*conflictError](err); ok {
		return c.status, nil
	}
	return "", err
}

type conflictError struct{ status gobworker.Status }

func (c *conflictError) Error() string {
	return fmt.Sprintf("%v: %s", gobworker.ErrConflict, c.status)
}
func (c *conflictError) Is(target error) bool { return target == gobworker.ErrConflict }

// update conditions on the item existing through the status check, since UpdateItem would create it.
func (t *Table[M]) update(ctx context.Context, partition, jobID string, in *dynamodb.UpdateItemInput) (map[string]types.AttributeValue, error) {
	in.TableName = &t.name
	in.Key = key(partition, jobID)
	in.ReturnValuesOnConditionCheckFailure = types.ReturnValuesOnConditionCheckFailureAllOld
	out, err := t.api.UpdateItem(ctx, in)
	if ccf, ok := errors.AsType[*types.ConditionalCheckFailedException](err); ok {
		if len(ccf.Item) == 0 {
			return nil, gobworker.ErrNotFound
		}
		return nil, &conflictError{status: gobworker.Status(stringOf(ccf.Item[attrStatus]))}
	}
	if err != nil {
		return nil, fmt.Errorf("dynamostore: can't update the job item: %w", err)
	}
	return out.Attributes, nil
}

func (t *Table[M]) decode(partition, jobID string, av map[string]types.AttributeValue) (gobworker.Item[M], error) {
	var f gobworker.Fields
	for k, v := range av {
		if s, ok := v.(*types.AttributeValueMemberS); ok && !reserved[k] {
			if f.Meta == nil {
				f.Meta = map[string]string{}
			}
			f.Meta[k] = s.Value
		}
	}
	if b, ok := av[attrPayload].(*types.AttributeValueMemberB); ok {
		f.Payload = b.Value
	}
	m, err := t.codec.Restore(gobworker.Ref{Partition: partition, ID: jobID, Kind: stringOf(av[attrKind])}, f)
	if err != nil {
		return gobworker.Item[M]{}, fmt.Errorf("dynamostore: can't restore the message: %w", err)
	}
	it := gobworker.Item[M]{
		Message:       m,
		Service:       stringOf(av[attrService]),
		Status:        gobworker.Status(stringOf(av[attrStatus])),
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
			return gobworker.Item[M]{}, fmt.Errorf("dynamostore: can't read %s: %w", tf.name, err)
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
			return gobworker.Item[M]{}, fmt.Errorf("dynamostore: can't read %s: %w", nf.name, err)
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
