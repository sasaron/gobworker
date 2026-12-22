package dynamostore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/sasaron/gobworker/internal/dynamostore"
	"github.com/sasaron/gobworker/internal/worker"
)

// Other processes read and write the same items, so keys and attributes are fixed as values.

type msg struct {
	ID, Kind, Tenant, ActorKind, ActorID string
	Payload                              []byte
}

func (m msg) JobRef() worker.Ref {
	return worker.Ref{Partition: m.Tenant, ID: m.ID, Kind: m.Kind}
}

type codec struct{}

func (codec) Fields(m msg) (map[string]string, []byte, error) {
	return map[string]string{"actor_kind": m.ActorKind, "actor_id": m.ActorID}, m.Payload, nil
}

func (codec) Restore(ref worker.Ref, meta map[string]string, payload []byte) (msg, error) {
	return msg{ID: ref.ID, Kind: ref.Kind, Tenant: ref.Partition, ActorKind: meta["actor_kind"], ActorID: meta["actor_id"], Payload: payload}, nil
}

type recordingAPI struct {
	put     *dynamodb.PutItemInput
	updates []*dynamodb.UpdateItemInput
	query   *dynamodb.QueryInput
	gets    []*dynamodb.GetItemInput
	item    map[string]types.AttributeValue
	// rows are what the index returns.
	rows []map[string]types.AttributeValue
}

func (a *recordingAPI) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	a.put = in
	return &dynamodb.PutItemOutput{}, nil
}

func (a *recordingAPI) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	a.gets = append(a.gets, in)
	return &dynamodb.GetItemOutput{Item: a.item}, nil
}

func (a *recordingAPI) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	a.updates = append(a.updates, in)
	return &dynamodb.UpdateItemOutput{Attributes: a.item}, nil
}

func (a *recordingAPI) Query(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	a.query = in
	return &dynamodb.QueryOutput{Items: a.rows}, nil
}

func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func n(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }

var (
	zone    = time.FixedZone("UTC+9", 9*60*60)
	wireNow = time.Date(2026, 9, 21, 10, 0, 0, 123456000, zone)
	opts    = worker.Options{Location: zone}
)

func wireMessage(tenant string) msg {
	return msg{ID: "job-1", Kind: "import", Tenant: tenant, ActorKind: "user", ActorID: "user-1", Payload: []byte("plan-1")}
}

var avCmp = cmp.Options{cmpopts.IgnoreUnexported(
	types.AttributeValueMemberS{}, types.AttributeValueMemberN{}, types.AttributeValueMemberB{},
)}

func table(t *testing.T, api dynamostore.API, c worker.ItemCodec[msg], o worker.Options) *dynamostore.Table[msg] {
	t.Helper()
	tb, err := dynamostore.New(api, "jobs", c, o)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return tb
}

func TestTable_Take_Wire(t *testing.T) {
	for pk, tenant := range map[string]string{
		"TENANT#t-1#JOB#job-1": "TENANT#t-1",
		"GROUP#g-1#JOB#job-1":  "GROUP#g-1",
		"GLOBAL#JOB#job-1":     "GLOBAL",
	} {
		t.Run(pk, func(t *testing.T) {
			api := &recordingAPI{}
			if _, err := table(t, api, codec{}, opts).Take(t.Context(), "reports", wireMessage(tenant), 5*time.Minute, wireNow); err != nil {
				t.Fatalf("Take() error = %v", err)
			}
			want := map[string]types.AttributeValue{
				"pk":          s(pk),
				"sk":          s("JOB"),
				"service":     s("reports"),
				"kind":        s("import"),
				"status":      s("running"),
				"actor_kind":  s("user"),
				"actor_id":    s("user-1"),
				"created_at":  s("2026-09-21T10:00:00.123456+09:00"),
				"lease_until": s("2026-09-21T10:05:00.123456+09:00"),
				"attempt":     n("1"),
				"failures":    n("0"),
				"payload":     &types.AttributeValueMemberB{Value: []byte("plan-1")},
			}
			if token, ok := api.put.Item["take_token"].(*types.AttributeValueMemberB); !ok || len(token.Value) != 16 {
				t.Errorf("take_token = %v, want 16 bytes", api.put.Item["take_token"])
			}
			delete(api.put.Item, "take_token")
			if *api.put.TableName != "jobs" || *api.put.ConditionExpression != "attribute_not_exists(#pk)" {
				t.Errorf("table = %s, condition = %s", *api.put.TableName, *api.put.ConditionExpression)
			}
			if got := api.put.ReturnValuesOnConditionCheckFailure; got != "ALL_OLD" {
				t.Errorf("returned on a failed condition = %q, want ALL_OLD", got)
			}
			if diff := cmp.Diff(want, api.put.Item, avCmp); diff != "" {
				t.Errorf("item (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTable_Get_Wire(t *testing.T) {
	api := &recordingAPI{item: map[string]types.AttributeValue{
		"pk":               s("TENANT#t-1#JOB#job-1"),
		"sk":               s("JOB"),
		"service":          s("reports"),
		"kind":             s("import"),
		"status":           s("failed"),
		"actor_kind":       s("user"),
		"actor_id":         s("user-1"),
		"created_at":       s("2026-09-21T10:00:00.123456+09:00"),
		"finished_at":      s("2026-09-21T11:00:00.000000+09:00"),
		"lease_until":      s("2026-09-21T10:05:00.123456+09:00"),
		"attempt":          n("3"),
		"failures":         n("2"),
		"released_attempt": n("1"),
		"failure_attempt":  n("3"),
		"failure_reason":   s("boom"),
		"result":           s("result-1"),
		"total":            n("10"),
		"succeeded":        n("7"),
		"failed":           n("3"),
		"expires_at":       n("1797000000"),
		"payload":          &types.AttributeValueMemberB{Value: []byte("plan-1")},
	}}
	got, err := table(t, api, codec{}, opts).Get(t.Context(), "TENANT#t-1", "job-1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	want := worker.Item[msg]{
		Message:         wireMessage("TENANT#t-1"),
		Service:         "reports",
		Status:          worker.StatusFailed,
		CreatedAt:       time.Date(2026, 9, 21, 10, 0, 0, 123456000, zone),
		FinishedAt:      time.Date(2026, 9, 21, 11, 0, 0, 0, zone),
		LeaseUntil:      time.Date(2026, 9, 21, 10, 5, 0, 123456000, zone),
		Attempt:         3,
		Failures:        2,
		ReleasedAttempt: 1,
		FailureAttempt:  3,
		FailureReason:   "boom",
		Result:          "result-1",
		Progress:        worker.Progress{Total: 10, Succeeded: 7, Failed: 3},
	}
	if diff := cmp.Diff(want, got, cmpopts.EquateApproxTime(0)); diff != "" {
		t.Errorf("item (-want +got):\n%s", diff)
	}
}

func running(failures string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": s("TENANT#t-1#JOB#job-1"), "sk": s("JOB"), "service": s("reports"), "kind": s("import"),
		"status": s("running"), "attempt": n("1"), "failures": n(failures),
	}
}

// The index "failed" holds an item once it has failed_in, so each write that fails a job sets it.
func TestTable_FailingWrites_CopyTheServiceToFailedIn(t *testing.T) {
	claim := worker.Claim{Partition: "TENANT#t-1", JobID: "job-1", Attempt: 1}
	for name, tc := range map[string]struct {
		write func(*dynamostore.Table[msg]) error
		want  string
	}{
		"permanent failure": {
			write: func(tb *dynamostore.Table[msg]) error {
				_, err := tb.Fail(t.Context(), claim, "boom", true, 5, wireNow)
				return err
			},
			want: "SET #failures = #failures + :one, #failureAttempt = :attempt, #reason = :reason, #lease = :now, " +
				"#status = :failed, #finished = :now, #expires = :expires, #failedIn = #service",
		},
		"failure at the limit": {
			write: func(tb *dynamostore.Table[msg]) error {
				_, err := tb.Fail(t.Context(), claim, "boom", false, 1, wireNow)
				return err
			},
			want: "SET #status = :failed, #finished = :now, #expires = :expires, #failedIn = #service",
		},
		"takeover at the limit": {
			write: func(tb *dynamostore.Table[msg]) error {
				seen := worker.Item[msg]{Message: wireMessage("TENANT#t-1"), Attempt: 1}
				_, err := tb.Retake(t.Context(), seen, true, 1, 5*time.Minute, wireNow)
				return err
			},
			want: "SET #token = :token, #failures = :failures, #status = :failed, #finished = :now, #expires = :expires, #failedIn = #service, #reason = :reason",
		},
	} {
		t.Run(name, func(t *testing.T) {
			api := &recordingAPI{item: running("1")}
			if err := tc.write(table(t, api, codec{}, opts)); err != nil {
				t.Fatalf("write error = %v", err)
			}
			last := api.updates[len(api.updates)-1]
			if *last.UpdateExpression != tc.want {
				t.Errorf("update = %s, want %s", *last.UpdateExpression, tc.want)
			}
			if last.ExpressionAttributeNames["#failedIn"] != "failed_in" || last.ExpressionAttributeNames["#service"] != "service" {
				t.Errorf("names = %v, want #failedIn and #service", last.ExpressionAttributeNames)
			}
		})
	}
}

func TestTable_Updates_Wire(t *testing.T) {
	claim := worker.Claim{Partition: "TENANT#t-1", JobID: "job-1", Attempt: 1}
	for name, tc := range map[string]struct {
		write             func(*dynamostore.Table[msg]) error
		update, condition string
	}{
		"takeover": {
			write: func(tb *dynamostore.Table[msg]) error {
				seen := worker.Item[msg]{Message: wireMessage("TENANT#t-1"), Attempt: 1}
				_, err := tb.Retake(t.Context(), seen, true, 5, 5*time.Minute, wireNow)
				return err
			},
			update:    "SET #token = :token, #failures = :failures, #attempt = :next, #lease = :leaseUntil, #status = :running",
			condition: "#status IN (:running, :finalizing) AND #attempt = :seenAttempt AND #failures = :seen AND #lease < :now",
		},
		"failure below the limit": {
			write: func(tb *dynamostore.Table[msg]) error {
				_, err := tb.Fail(t.Context(), claim, "boom", false, 5, wireNow)
				return err
			},
			update: "SET #failures = #failures + :one, #failureAttempt = :attempt, #reason = :reason, #lease = :now",
			condition: "#status IN (:running, :canceling, :finalizing) AND #attempt = :attempt AND " +
				"(attribute_not_exists(#failureAttempt) OR #failureAttempt <> :attempt)",
		},
		"release": {
			write:     func(tb *dynamostore.Table[msg]) error { return tb.Release(t.Context(), claim, wireNow) },
			update:    "SET #released = :attempt, #lease = :now",
			condition: "#status IN (:running, :canceling, :finalizing) AND #attempt = :attempt",
		},
	} {
		t.Run(name, func(t *testing.T) {
			api := &recordingAPI{item: running("1")}
			if err := tc.write(table(t, api, codec{}, opts)); err != nil {
				t.Fatalf("write error = %v", err)
			}
			if len(api.updates) != 1 {
				t.Fatalf("updates = %d, want 1", len(api.updates))
			}
			if got := *api.updates[0].UpdateExpression; got != tc.update {
				t.Errorf("update = %s, want %s", got, tc.update)
			}
			if got := *api.updates[0].ConditionExpression; got != tc.condition {
				t.Errorf("condition = %s, want %s", got, tc.condition)
			}
		})
	}
}

func failedItem(key string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": s(key), "sk": s("JOB"), "service": s("reports"), "kind": s("import"), "status": s("failed"),
		"failed_in": s("reports"), "finished_at": s("2026-09-21T11:00:00.000000+09:00"), "attempt": n("1"), "failures": n("1"),
	}
}

func TestTable_Failed_Wire(t *testing.T) {
	api := &recordingAPI{
		rows: []map[string]types.AttributeValue{{"pk": s("TENANT#t-1#JOB#job-1"), "sk": s("JOB")}},
		item: failedItem("TENANT#t-1#JOB#job-1"),
	}
	var got []worker.Item[msg]
	for it, err := range table(t, api, codec{}, opts).Failed(t.Context(), "reports", wireNow) {
		if err != nil {
			t.Fatalf("Failed() error = %v", err)
		}
		got = append(got, it)
	}

	want := &dynamodb.QueryInput{
		TableName:                 new("jobs"),
		IndexName:                 new("failed"),
		KeyConditionExpression:    new("#failedIn = :service AND #finished >= :since"),
		ExpressionAttributeNames:  map[string]string{"#failedIn": "failed_in", "#finished": "finished_at"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":service": s("reports"), ":since": s("2026-09-21T10:00:00.123456+09:00")},
		ScanIndexForward:          new(false),
	}
	if diff := cmp.Diff(want, api.query, avCmp, cmpopts.IgnoreUnexported(dynamodb.QueryInput{})); diff != "" {
		t.Errorf("query (-want +got):\n%s", diff)
	}
	key := map[string]types.AttributeValue{"pk": s("TENANT#t-1#JOB#job-1"), "sk": s("JOB")}
	if len(api.gets) != 1 || !*api.gets[0].ConsistentRead || cmp.Diff(key, api.gets[0].Key, avCmp) != "" {
		t.Errorf("reads = %+v, want one consistent read of the job", api.gets)
	}
	if len(got) != 1 || got[0].Status != worker.StatusFailed || got[0].Message.Tenant != "TENANT#t-1" || got[0].Message.ID != "job-1" {
		t.Errorf("Failed() = %+v, want the failed job-1 of TENANT#t-1", got)
	}
}

func TestTable_FailedWithTheInfixInThePartition_SplitsAtTheLast(t *testing.T) {
	const key = "A#JOB#B#JOB#job-1"
	api := &recordingAPI{rows: []map[string]types.AttributeValue{{"pk": s(key), "sk": s("JOB")}}, item: failedItem(key)}
	var got []worker.Item[msg]
	for it, err := range table(t, api, codec{}, opts).Failed(t.Context(), "reports", wireNow) {
		if err != nil {
			t.Fatalf("Failed() error = %v", err)
		}
		got = append(got, it)
	}

	if len(got) != 1 || got[0].Message.Tenant != "A#JOB#B" || got[0].Message.ID != "job-1" {
		t.Errorf("Failed() = %+v, want job-1 of the partition A#JOB#B", got)
	}
}

func TestTable_FailedWhenTheItemIsNoLongerFailed_LeavesItOut(t *testing.T) {
	api := &recordingAPI{rows: []map[string]types.AttributeValue{{"pk": s("TENANT#t-1#JOB#job-1"), "sk": s("JOB")}}, item: running("0")}
	for it, err := range table(t, api, codec{}, opts).Failed(t.Context(), "reports", wireNow) {
		t.Errorf("Failed() yielded %+v, %v, want nothing", it, err)
	}
}

// metaCodec returns its key as meta.
type metaCodec struct {
	codec
	key string
}

func (c metaCodec) Fields(msg) (map[string]string, []byte, error) {
	return map[string]string{c.key: "x"}, nil, nil
}

func TestTable_TakeWithMetaKeyOfTheDriver_Rejected(t *testing.T) {
	for _, tc := range []struct{ key, want string }{
		{"failed_in", `gobworker: invalid message: dynamostore: meta key "failed_in" is an item attribute`},
		{"take_token", `gobworker: invalid message: dynamostore: meta key "take_token" is an item attribute`},
	} {
		t.Run(tc.key, func(t *testing.T) {
			_, err := table(t, &recordingAPI{}, metaCodec{key: tc.key}, opts).Take(t.Context(), "reports", wireMessage("TENANT#t-1"), 5*time.Minute, wireNow)
			if err == nil || err.Error() != tc.want {
				t.Errorf("Take() error = %v, want %s", err, tc.want)
			}
		})
	}
}

// appliedAPI refuses each update as DynamoDB does when item already holds it.
type appliedAPI struct{ recordingAPI }

func (a *appliedAPI) UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return nil, &types.ConditionalCheckFailedException{Item: a.item}
}

func TestTable_FailAlreadyWritten_ReturnsTheItem(t *testing.T) {
	item := failedItem("TENANT#t-1#JOB#job-1")
	item["failure_attempt"] = n("1")
	api := &appliedAPI{recordingAPI{item: item}}
	got, err := table(t, api, codec{}, opts).Fail(t.Context(), worker.Claim{Partition: "TENANT#t-1", JobID: "job-1", Attempt: 1}, "boom", true, 5, wireNow)
	if err != nil || got.Status != worker.StatusFailed || got.Failures != 1 {
		t.Errorf("Fail() = %+v, %v, want the failed item", got, err)
	}
}

func TestTable_FailOfAnEarlierAttempt_Conflicts(t *testing.T) {
	item := running("1")
	item["attempt"], item["failure_attempt"] = n("2"), n("1")
	api := &appliedAPI{recordingAPI{item: item}}
	if _, err := table(t, api, codec{}, opts).Fail(t.Context(), worker.Claim{Partition: "TENANT#t-1", JobID: "job-1", Attempt: 1}, "boom", false, 5, wireNow); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("Fail() error = %v, want ErrConflict", err)
	}
}

// resentAPI answers a take as DynamoDB answers the SDK's second send of a write whose first answer
// was lost. A token replaces the one the take sent.
type resentAPI struct {
	recordingAPI
	token []byte
}

func (a *resentAPI) refuse(token types.AttributeValue, returned types.ReturnValuesOnConditionCheckFailure) error {
	if returned != types.ReturnValuesOnConditionCheckFailureAllOld {
		return &types.ConditionalCheckFailedException{}
	}
	if a.token != nil {
		token = &types.AttributeValueMemberB{Value: a.token}
	}
	a.item["take_token"] = token
	return &types.ConditionalCheckFailedException{Item: a.item}
}

func (a *resentAPI) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	return nil, a.refuse(in.Item["take_token"], in.ReturnValuesOnConditionCheckFailure)
}

func (a *resentAPI) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return nil, a.refuse(in.ExpressionAttributeValues[":token"], in.ReturnValuesOnConditionCheckFailure)
}

func itemAt(attempt, failures string) map[string]types.AttributeValue {
	item := running(failures)
	item["attempt"] = n(attempt)
	return item
}

func TestTable_TakeAlreadyWritten_ReturnsTheItem(t *testing.T) {
	api := &resentAPI{recordingAPI: recordingAPI{item: itemAt("1", "0")}}
	got, err := table(t, api, codec{}, opts).Take(t.Context(), "reports", wireMessage("TENANT#t-1"), 5*time.Minute, wireNow)
	if err != nil || got.Attempt != 1 || got.Status != worker.StatusRunning {
		t.Errorf("Take() = %+v, %v, want attempt 1 running", got, err)
	}
}

func TestTable_TakeOfAnItemTakenByAnother_Exists(t *testing.T) {
	for name, tc := range map[string]struct {
		attempt string
		token   []byte
	}{
		"another token": {attempt: "1", token: []byte("0123456789abcdef")},
		// A worker of an earlier release took over and left the token.
		"a later attempt": {attempt: "2"},
	} {
		t.Run(name, func(t *testing.T) {
			api := &resentAPI{recordingAPI: recordingAPI{item: itemAt(tc.attempt, "0")}, token: tc.token}
			_, err := table(t, api, codec{}, opts).Take(t.Context(), "reports", wireMessage("TENANT#t-1"), 5*time.Minute, wireNow)
			if !errors.Is(err, worker.ErrExists) {
				t.Errorf("Take() error = %v, want ErrExists", err)
			}
		})
	}
}

// A worker of an earlier release failed the job at the limit and left the token and the attempt.
func TestTable_TakeOfItsItemFailedByAnother_Exists(t *testing.T) {
	api := &resentAPI{recordingAPI: recordingAPI{item: failedItem("TENANT#t-1#JOB#job-1")}}
	_, err := table(t, api, codec{}, opts).Take(t.Context(), "reports", wireMessage("TENANT#t-1"), 5*time.Minute, wireNow)
	if !errors.Is(err, worker.ErrExists) {
		t.Errorf("Take() error = %v, want ErrExists", err)
	}
}

func TestTable_RetakeAlreadyWritten_ReturnsTheItem(t *testing.T) {
	api := &resentAPI{recordingAPI: recordingAPI{item: itemAt("2", "1")}}
	seen := worker.Item[msg]{Message: wireMessage("TENANT#t-1"), Attempt: 1}
	got, err := table(t, api, codec{}, opts).Retake(t.Context(), seen, true, 5, 5*time.Minute, wireNow)
	if err != nil || got.Attempt != 2 || got.Failures != 1 {
		t.Errorf("Retake() = %+v, %v, want attempt 2 with 1 failure", got, err)
	}
}

func TestTable_RetakeAtTheLimitAlreadyWritten_ReturnsTheItem(t *testing.T) {
	api := &resentAPI{recordingAPI: recordingAPI{item: failedItem("TENANT#t-1#JOB#job-1")}}
	seen := worker.Item[msg]{Message: wireMessage("TENANT#t-1"), Attempt: 1}
	got, err := table(t, api, codec{}, opts).Retake(t.Context(), seen, true, 1, 5*time.Minute, wireNow)
	if err != nil || got.Status != worker.StatusFailed || got.Failures != 1 {
		t.Errorf("Retake() = %+v, %v, want the failed item", got, err)
	}
}

func TestTable_RetakeOfAnItemTakenByAnother_Conflicts(t *testing.T) {
	api := &resentAPI{recordingAPI: recordingAPI{item: itemAt("2", "1")}, token: []byte("0123456789abcdef")}
	seen := worker.Item[msg]{Message: wireMessage("TENANT#t-1"), Attempt: 1}
	if _, err := table(t, api, codec{}, opts).Retake(t.Context(), seen, true, 5, 5*time.Minute, wireNow); !errors.Is(err, worker.ErrConflict) {
		t.Errorf("Retake() error = %v, want ErrConflict", err)
	}
}
