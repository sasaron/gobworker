package dynamostore_test

import (
	"context"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/sasaron/gobworker/internal/dynamostore"
	"github.com/sasaron/gobworker/internal/storetest"
	"github.com/sasaron/gobworker/internal/worker"
)

// client talks to the emulator at GOBWORKER_AWS_ENDPOINT and skips the test without one.
func client(t *testing.T) *dynamodb.Client {
	t.Helper()
	ep := os.Getenv("GOBWORKER_AWS_ENDPOINT")
	if ep == "" || testing.Short() {
		t.Skip("GOBWORKER_AWS_ENDPOINT is not set")
	}
	return dynamodb.New(dynamodb.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(ep),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		}),
	})
}

// tempTable creates a table with the documented keys and deletes it after the test.
func tempTable(t *testing.T, api *dynamodb.Client) string {
	t.Helper()
	name := "gobworker-test-" + storetest.RandomID()
	_, err := api.CreateTable(t.Context(), &dynamodb.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("failed_in"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("finished_at"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String("failed"),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String("failed_in"), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String("finished_at"), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
		}},
	})
	if err != nil {
		t.Fatalf("CreateTable() error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = api.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: aws.String(name)})
	})
	if err := dynamodb.NewTableExistsWaiter(api).Wait(t.Context(), &dynamodb.DescribeTableInput{TableName: aws.String(name)}, time.Minute); err != nil {
		t.Fatalf("table not active: %v", err)
	}
	return name
}

func TestTable_Conformance_Integration(t *testing.T) {
	api := client(t)
	name := tempTable(t, api)
	tb, err := dynamostore.New(api, name, storetest.Codec{}, worker.Options{Location: storetest.Zone})
	if err != nil {
		t.Fatal(err)
	}
	storetest.Run(t, func(*testing.T) storetest.Store { return tb })
}

// Terminal items get expires_at for TTL; others don't.
func TestTable_ExpiresAt_Integration(t *testing.T) {
	api := client(t)
	name := tempTable(t, api)
	tb, err := dynamostore.New(api, name, storetest.Codec{}, worker.Options{Location: storetest.Zone})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 9, 21, 10, 0, 0, 0, storetest.Zone)
	m := storetest.NewMsg()
	raw := func() map[string]types.AttributeValue {
		out, getErr := api.GetItem(t.Context(), &dynamodb.GetItemInput{
			TableName:      aws.String(name),
			Key:            map[string]types.AttributeValue{"pk": s(m.Tenant + "#JOB#" + m.ID), "sk": s("JOB")},
			ConsistentRead: aws.Bool(true),
		})
		if getErr != nil {
			t.Fatalf("GetItem() error = %v", getErr)
		}
		return out.Item
	}
	it, err := tb.Take(t.Context(), "reports", m, time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := raw()["expires_at"]; ok {
		t.Error("a running item has expires_at")
	}
	if _, err := tb.Fail(t.Context(), worker.ClaimOf(it), "boom", true, worker.DefaultMaxErrors, now); err != nil {
		t.Fatal(err)
	}
	got, _ := raw()["expires_at"].(*types.AttributeValueMemberN)
	if want := strconv.FormatInt(now.Add(worker.DefaultRetention).Unix(), 10); got == nil || got.Value != want {
		t.Errorf("expires_at = %v, want %s", got, want)
	}
}

// losing sends a write and answers 500 instead when lose is set, once.
type losing struct{ lose bool }

func (l *losing) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(r)
	target := r.Header.Get("X-Amz-Target")
	if err != nil || !l.lose || !strings.HasSuffix(target, ".PutItem") && !strings.HasSuffix(target, ".UpdateItem") {
		return res, err
	}
	l.lose = false
	_ = res.Body.Close()
	return &http.Response{
		StatusCode: http.StatusInternalServerError,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(`{"__type":"com.amazonaws.dynamodb.v20120810#InternalServerError"}`)),
		Request:    r,
	}, nil
}

// losingTable returns a table whose client loses an answer when the transport's lose is set.
func losingTable(t *testing.T) (*dynamostore.Table[storetest.Msg], *losing) {
	t.Helper()
	api := client(t)
	name := tempTable(t, api)
	transport := &losing{}
	o := api.Options()
	o.HTTPClient = &http.Client{Transport: transport}
	tb, err := dynamostore.New(dynamodb.New(o), name, storetest.Codec{}, worker.Options{Location: storetest.Zone})
	if err != nil {
		t.Fatal(err)
	}
	return tb, transport
}

func TestTable_TakeAnswerLost_ReturnsTheTake_Integration(t *testing.T) {
	tb, transport := losingTable(t)
	transport.lose = true
	it, err := tb.Take(t.Context(), "reports", storetest.NewMsg(), time.Minute, time.Date(2026, 9, 21, 10, 0, 0, 0, storetest.Zone))
	if err != nil || transport.lose || it.Attempt != 1 {
		t.Errorf("Take() = %+v, %v, want attempt 1 after a lost answer", it, err)
	}
}

func TestTable_RetakeAnswerLost_CountsOneFailure_Integration(t *testing.T) {
	tb, transport := losingTable(t)
	now := time.Date(2026, 9, 21, 10, 0, 0, 0, storetest.Zone)
	it, err := tb.Take(t.Context(), "reports", storetest.NewMsg(), time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	transport.lose = true
	it, err = tb.Retake(t.Context(), it, true, worker.DefaultMaxErrors, time.Minute, now.Add(2*time.Minute))
	if err != nil || transport.lose || it.Attempt != 2 || it.Failures != 1 {
		t.Errorf("Retake() = %+v, %v, want attempt 2 with 1 failure after a lost answer", it, err)
	}
}
