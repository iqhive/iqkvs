module github.com/iqhive/iqkvs/codec/msgpack

go 1.26.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/iqhive/iqkvs v0.0.0
	github.com/vmihailenco/msgpack/v5 v5.4.1
)

require github.com/vmihailenco/tagparser/v2 v2.0.0 // indirect

replace github.com/iqhive/iqkvs v0.0.0 => ../..
