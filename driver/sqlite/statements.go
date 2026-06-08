package sqlite

import (
	"slices"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// statements is this engine's text for the catalogue, one file per group.
func statements() []sqlkv.Statement {
	return slices.Concat(
		pointStatements(),
		ttlStatements(),
		versionsStatements(),
		scanStatements(),
		batchStatements(),
		durabilityStatements(),
	)
}

// strategies sets each group's strategies on the spec, from the group's own
// file.
func strategies(sp *sqlkv.Spec) {
	ttlStrategies(sp)
	versionsStrategies(sp)
	scanStrategies(sp)
	batchStrategies(sp)
	durabilityStrategies(sp)
}
