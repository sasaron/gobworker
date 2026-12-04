package memstore_test

import (
	"errors"
	"testing"

	"github.com/sasaron/gobworker/pkg/gobworker"
	"github.com/sasaron/gobworker/pkg/memstore"
)

type msg struct{}

func (msg) JobRef() gobworker.Ref { return gobworker.Ref{} }

type itemCodec struct{}

func (itemCodec) Fields(msg) (map[string]string, []byte, error) { return nil, nil, nil }

func (itemCodec) Restore(gobworker.Ref, map[string]string, []byte) (msg, error) { return msg{}, nil }

// An empty store has no items.
func TestStore_GetMissing_NotFound(t *testing.T) {
	s := memstore.New[msg](itemCodec{})
	if _, err := s.Get(t.Context(), "tenant-1", "job-1"); !errors.Is(err, gobworker.ErrNotFound) {
		t.Errorf("Get() error = %v, want ErrNotFound", err)
	}
}
