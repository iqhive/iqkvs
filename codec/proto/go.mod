module github.com/iqhive/iqkvs/codec/proto

go 1.27.0

require (
	// Select the root API version for this module's release preparation.
	// The workspace supplies local modules during development. Publish only
	// after the required dependency versions are available, and verify the
	// consumer graph without workspace replacements before tagging.
	github.com/iqhive/iqkvs v0.0.0
	google.golang.org/protobuf v1.36.11
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
