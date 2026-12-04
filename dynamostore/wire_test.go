package dynamostore_test

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/sasaron/gobworker"
	"github.com/sasaron/gobworker/dynamostore"
)

// Other processes read and write the same items, so keys and attributes are fixed as values.

type msg struct {
	ID, Kind, Tenant, ActorKind, ActorID string
	Payload                              []byte
}

func (m msg) JobRef() gobworker.Ref {
	return gobworker.Ref{Partition: m.Tenant, ID: m.ID, Kind: m.Kind}
}

type codec struct{}

func (codec) Fields(m msg) (gobworker.Fields, error) {
	return gobworker.Fields{Meta: map[string]string{"actor_kind": m.ActorKind, "actor_id": m.ActorID}, Payload: m.Payload}, nil
}

func (codec) Restore(ref gobworker.Ref, f gobworker.Fields) (msg, error) {
	return msg{ID: ref.ID, Kind: ref.Kind, Tenant: ref.Partition, ActorKind: f.Meta["actor_kind"], ActorID: f.Meta["actor_id"], Payload: f.Payload}, nil
}

type recordingAPI struct {
	put  *dynamodb.PutItemInput
	item map[string]types.AttributeValue
}

func (a *recordingAPI) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	a.put = in
	return &dynamodb.PutItemOutput{}, nil
}

func (a *recordingAPI) GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{Item: a.item}, nil
}

func (a *recordingAPI) UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return &dynamodb.UpdateItemOutput{Attributes: a.item}, nil
}

func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func n(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }

var (
	zone    = time.FixedZone("UTC+9", 9*60*60)
	wireNow = time.Date(2026, 9, 21, 10, 0, 0, 123456000, zone)
	opts    = gobworker.Options{Location: zone}
)

func wireMessage(tenant string) msg {
	return msg{ID: "job-1", Kind: "import", Tenant: tenant, ActorKind: "user", ActorID: "user-1", Payload: []byte("plan-1")}
}

var avCmp = cmp.Options{cmpopts.IgnoreUnexported(
	types.AttributeValueMemberS{}, types.AttributeValueMemberN{}, types.AttributeValueMemberB{},
)}

func table(t *testing.T, api dynamostore.API, c gobworker.ItemCodec[msg], o gobworker.Options) *dynamostore.Table[msg] {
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
			if *api.put.TableName != "jobs" || *api.put.ConditionExpression != "attribute_not_exists(#pk)" {
				t.Errorf("table = %s, condition = %s", *api.put.TableName, *api.put.ConditionExpression)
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
	want := gobworker.Item[msg]{
		Message:         wireMessage("TENANT#t-1"),
		Service:         "reports",
		Status:          gobworker.StatusFailed,
		CreatedAt:       time.Date(2026, 9, 21, 10, 0, 0, 123456000, zone),
		FinishedAt:      time.Date(2026, 9, 21, 11, 0, 0, 0, zone),
		LeaseUntil:      time.Date(2026, 9, 21, 10, 5, 0, 123456000, zone),
		Attempt:         3,
		Failures:        2,
		ReleasedAttempt: 1,
		FailureAttempt:  3,
		FailureReason:   "boom",
		Result:          "result-1",
		Progress:        gobworker.Progress{Total: 10, Succeeded: 7, Failed: 3},
	}
	if diff := cmp.Diff(want, got, cmpopts.EquateApproxTime(0)); diff != "" {
		t.Errorf("item (-want +got):\n%s", diff)
	}
}
