module github.com/iqhive/iqkvs/driver/goredis

go 1.27.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/alicebob/miniredis/v2 v2.35.0
	github.com/iqhive/iqkvs v0.0.0
	github.com/redis/go-redis/v9 v9.17.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/yuin/gopher-lua v1.1.1 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
