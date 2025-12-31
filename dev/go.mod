module github.com/iqhive/iqkvs/dev

go 1.25.0

require github.com/iqhive/iqkvs v0.0.0

// The development module is never tagged and never published, so the rule that
// nested modules resolve the root by version does not apply to it: there is no
// consumer for whom this replacement could be wrong. It is here because the
// tools are tested against the API they generate for, and without it every
// GOWORK=off check would need a pushed tag before the tool that produces the
// tag's contents could be tested.
replace github.com/iqhive/iqkvs => ../

require (
	github.com/iqhive/iqkvs/driver/bbolt v0.0.0
	go.etcd.io/bbolt v1.4.3
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/yuin/gopher-lua v1.1.1 // indirect
	golang.org/x/sys v0.31.0 // indirect
	golang.org/x/tools v0.31.0 // indirect
)

replace github.com/iqhive/iqkvs/driver/bbolt => ../driver/bbolt

require (
	github.com/bradfitz/gomemcache v0.0.0-20250403213759-d7e81fcaebc2
	github.com/iqhive/iqkvs/driver/memcached v0.0.0
)

replace github.com/iqhive/iqkvs/driver/memcached => ../driver/memcached

require (
	github.com/alicebob/miniredis/v2 v2.35.0
	github.com/iqhive/iqkvs/driver/redis v0.0.0
	github.com/redis/rueidis v1.0.60
)

replace github.com/iqhive/iqkvs/driver/redis => ../driver/redis

require (
	github.com/iqhive/iqkvs/driver/goredis v0.0.0
	github.com/redis/go-redis/v9 v9.17.0
	golang.org/x/exp v0.0.0-20230817173708-d852ddb80c63
)

replace github.com/iqhive/iqkvs/driver/goredis => ../driver/goredis
