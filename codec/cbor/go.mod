module github.com/iqhive/iqkvs/codec/cbor

go 1.27.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/fxamacker/cbor/v2 v2.7.0
	github.com/iqhive/iqkvs v0.0.0
)

require github.com/x448/float16 v0.8.4 // indirect

replace github.com/iqhive/iqkvs v0.0.0 => ../..
