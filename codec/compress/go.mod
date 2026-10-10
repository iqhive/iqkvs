module github.com/iqhive/iqkvs/codec/compress

go 1.27.0

require (
	// Select the root API version for this module's release preparation.
	// The workspace supplies local modules during development. Publish only
	// after the required dependency versions are available, and verify the
	// consumer graph without workspace replacements before tagging.
	github.com/iqhive/iqkvs v0.0.0
	github.com/klauspost/compress v1.20.0
	github.com/pierrec/lz4/v4 v4.1.30
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
