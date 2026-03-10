module github.com/iqhive/iqkvs/driver/mysql

go 1.26.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/go-sql-driver/mysql v1.8.1
	github.com/iqhive/iqkvs v0.0.0
)

require filippo.io/edwards25519 v1.1.0 // indirect

replace github.com/iqhive/iqkvs v0.0.0 => ../..
