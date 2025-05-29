module github.com/iqhive/iqkvs/codec/compress

go 1.24.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/iqhive/iqkvs v0.0.0
	github.com/klauspost/compress v1.18.0
	github.com/pierrec/lz4/v4 v4.1.22
)

require github.com/golang/snappy v0.0.4

replace github.com/iqhive/iqkvs v0.0.0 => ../..
