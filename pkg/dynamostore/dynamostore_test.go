package dynamostore_test

import (
	"testing"

	"github.com/sasaron/gobworker/pkg/dynamostore"
	"github.com/sasaron/gobworker/pkg/gobworker"
)

type msg struct{}

func (msg) JobRef() gobworker.Ref { return gobworker.Ref{} }

// A table needs an API to call.
func TestNew_NoAPI_Refused(t *testing.T) {
	_, err := dynamostore.New[msg](nil, "jobs", nil, gobworker.Options{})
	if err == nil || err.Error() != "dynamostore: missing API, table name or codec" {
		t.Errorf("New() error = %v, want dynamostore: missing API, table name or codec", err)
	}
}
