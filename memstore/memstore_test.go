package memstore_test

import (
	"testing"

	"github.com/sasaron/gobworker/internal/storetest"
	"github.com/sasaron/gobworker/memstore"
)

func TestStore_Conformance(t *testing.T) {
	storetest.Run(t, func(*testing.T) storetest.Store { return memstore.New[storetest.Msg](storetest.Codec{}) })
}
