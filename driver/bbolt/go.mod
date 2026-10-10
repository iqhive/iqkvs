module github.com/iqhive/iqkvs/driver/bbolt

go 1.27.0

// Select the root API version for this module's release preparation.
// The workspace supplies local modules during development. Publish only
// after the required dependency versions are available, and verify the
// consumer graph without workspace replacements before tagging.
require (
	github.com/iqhive/iqkvs v0.0.0
	go.etcd.io/bbolt v1.5.0
)

require golang.org/x/sys v0.45.0 // indirect

replace github.com/iqhive/iqkvs v0.0.0 => ../..
