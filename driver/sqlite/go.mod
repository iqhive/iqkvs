module github.com/iqhive/iqkvs/driver/sqlite

go 1.26.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/iqhive/iqkvs v0.0.0
	github.com/ncruces/go-sqlite3 v0.33.0
)

require (
	github.com/ncruces/go-sqlite3-wasm v1.0.1-0.20260321101821-261d0f98d39c // indirect
	github.com/ncruces/julianday v1.0.0 // indirect
	golang.org/x/sys v0.41.0 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
