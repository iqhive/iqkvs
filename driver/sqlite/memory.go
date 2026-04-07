package sqlite

import (
	"crypto/rand"
	"encoding/hex"

	"github.com/ncruces/go-sqlite3/vfs/memdb"
)

// A private memdb name prevents independent stores from sharing data. Its
// lifetime spans replacement connections and ends with the store.

// openMemory returns the target of an in-memory store.
func openMemory() target {
	var id [16]byte
	_, _ = rand.Read(id[:]) // crypto/rand.Read never fails
	// The VFS shares a database whose path begins with a slash, and keys it
	// by the path without the slash, which is the name Create and Delete
	// take.
	name := "iqkvs/" + hex.EncodeToString(id[:])
	memdb.Create(name, nil)
	return target{
		uri:     "file:/" + name + "?vfs=memdb",
		memory:  true,
		release: func() { memdb.Delete(name) },
	}
}
