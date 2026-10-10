module github.com/iqhive/iqkvs/codec/cbor

go 1.27.0

require (
	github.com/fxamacker/cbor/v2 v2.9.4
	// Select the root API version for this module's release preparation.
	// The workspace supplies local modules during development. Publish only
	// after the required dependency versions are available, and verify the
	// consumer graph without workspace replacements before tagging.
	github.com/iqhive/iqkvs v0.0.0
)

require github.com/x448/float16 v0.8.4 // indirect

replace github.com/iqhive/iqkvs v0.0.0 => ../..
