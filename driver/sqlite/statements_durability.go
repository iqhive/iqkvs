package sqlite

import "github.com/iqhive/iqkvs/internal/sqlkv"

// durabilityStatements is the sqlite-durability group's text.
func durabilityStatements() []sqlkv.Statement { return nil }

// durabilityStrategies sets the sqlite-durability group's strategies on the spec.
func durabilityStrategies(*sqlkv.Spec) {}
