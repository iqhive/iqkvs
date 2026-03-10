module github.com/iqhive/iqkvs/driver/redis

go 1.26.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/alicebob/miniredis/v2 v2.35.0
	github.com/iqhive/iqkvs v0.0.0
	github.com/redis/rueidis v1.0.60
)

require (
	github.com/yuin/gopher-lua v1.1.1 // indirect
	golang.org/x/sys v0.31.0 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
