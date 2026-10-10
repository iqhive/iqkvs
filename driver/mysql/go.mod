module github.com/iqhive/iqkvs/driver/mysql

go 1.27.0

// Select the root API version for this module's release preparation.
// The workspace supplies local modules during development. Publish only
// after the required dependency versions are available, and verify the
// consumer graph without workspace replacements before tagging.
require (
	github.com/go-sql-driver/mysql v1.10.1
	github.com/iqhive/iqkvs v0.0.0
)

require filippo.io/edwards25519 v1.2.0 // indirect

replace github.com/iqhive/iqkvs v0.0.0 => ../..
