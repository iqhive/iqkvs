module github.com/iqhive/iqkvs/codec/aead

go 1.26.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/iqhive/iqkvs v0.0.0
	golang.org/x/crypto v0.36.0
)

require golang.org/x/sys v0.31.0 // indirect

replace github.com/iqhive/iqkvs v0.0.0 => ../..
