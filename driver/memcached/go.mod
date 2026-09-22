module github.com/iqhive/iqkvs/driver/memcached

go 1.27.0

// Pin the root dependency to the release this module is built with.
require (
	github.com/bradfitz/gomemcache v0.0.0-20250403213759-d7e81fcaebc2
	github.com/iqhive/iqkvs v0.0.0
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
