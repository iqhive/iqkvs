package sqlkv

import (
	"context"

	"github.com/iqhive/iqkvs"
)

// WrapErrorForTest exposes the core's error rules to the external tests,
// which drive the executors through the fake driver and cannot import it
// from inside this package without a cycle.
func WrapErrorForTest(spec *Spec, ctx context.Context, op iqkvs.Operation, write bool, err error) error {
	return wrapError(ctx, spec, op, write, false, err)
}

// RenderCatalogForTest renders against a catalogue the test supplies, so that
// the external tests can run a row-group statement through an executor
// before any group has declared one.
func RenderCatalogForTest(d Dialect, names Names, sql []Statement, catalog []CatalogEntry) (Table, error) {
	return renderCatalog(d, names, sql, catalog)
}
