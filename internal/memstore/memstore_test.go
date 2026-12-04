package memstore_test

import (
	"testing"

	"github.com/sasaron/gobworker/internal/memstore"
	"github.com/sasaron/gobworker/internal/storetest"
)

func TestStore_Conformance(t *testing.T) {
	storetest.Run(t, func(*testing.T) storetest.Store { return memstore.New[storetest.Msg](storetest.Codec{}) })
}
