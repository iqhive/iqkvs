package dsn

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/namespace"
)

// wrapNamespace scopes a store to a prefix.
//
// It is a separate file so that the reason for the import is visible: the
// registry understands `ns` for every scheme, because a prefix means the same
// thing whatever the backend, and asking each driver to implement it would mean
// each driver implementing it slightly differently.
func wrapNamespace(store iqkvs.Store, prefix string) iqkvs.Store {
	return namespace.Prefix(store, prefix)
}
