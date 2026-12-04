// Package memstore keeps job items in memory, with the same conditions as the dynamostore driver. It
// is for tests and local runs: items are not shared between processes and never expire. The types
// here are aliases of the types in internal/memstore, which document their methods.
package memstore

import (
	"github.com/sasaron/gobworker/internal/memstore"
	"github.com/sasaron/gobworker/pkg/gobworker"
)

// Store is a gobworker.Store in memory.
type Store[M gobworker.Message] = memstore.Store[M]

// New returns an empty store.
func New[M gobworker.Message](codec gobworker.ItemCodec[M]) *Store[M] { return memstore.New(codec) }
