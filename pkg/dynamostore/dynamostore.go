// Package dynamostore keeps job items in one Amazon DynamoDB table, one item per job.
//
// The table has a string partition key "pk" and a string sort key "sk". Items are keyed
// "<partition>#JOB#<job ID>" and "JOB". Terminal items carry "expires_at" in epoch seconds for TTL.
// The driver calls GetItem, PutItem and UpdateItem, and Query on the index "failed" in Failed. The
// types here are aliases of the types in internal/dynamostore, which document their methods.
package dynamostore

import (
	"github.com/sasaron/gobworker/internal/dynamostore"
	"github.com/sasaron/gobworker/pkg/gobworker"
)

// API is the part of *dynamodb.Client the table calls.
type API = dynamostore.API

// Table is a gobworker.Store on one DynamoDB table.
type Table[M gobworker.Message] = dynamostore.Table[M]

// New uses Location and Retention of opts.
func New[M gobworker.Message](api API, table string, codec gobworker.ItemCodec[M], opts gobworker.Options) (*Table[M], error) {
	return dynamostore.New(api, table, codec, opts)
}
