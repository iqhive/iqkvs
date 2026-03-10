module github.com/iqhive/iqkvs/driver/bbolt

go 1.26.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/iqhive/iqkvs v0.0.0
	go.etcd.io/bbolt v1.4.3
)

require golang.org/x/sys v0.29.0 // indirect

replace github.com/iqhive/iqkvs v0.0.0 => ../..
