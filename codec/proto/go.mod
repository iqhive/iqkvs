module github.com/iqhive/iqkvs/codec/proto

go 1.24.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/iqhive/iqkvs v0.0.0
	google.golang.org/protobuf v1.36.5
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
