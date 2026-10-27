module github.com/iqhive/iqkvs/drivers/standard

go 1.27.0

// Select the root API version for this module's release preparation.
// The workspace supplies local modules during development. Publish only
// after the required dependency versions are available, and verify the
// consumer graph without workspace replacements before tagging.
require (
	github.com/iqhive/iqkvs v0.0.0
	github.com/iqhive/iqkvs/driver/etcd v0.0.0
	// Reached only by this module's own tests, which decide which of the two Redis
	// drivers answers redis:// by requiring the refusal when the other is registered
	// beside it.
	github.com/iqhive/iqkvs/driver/goredis v0.0.0
	github.com/iqhive/iqkvs/driver/memcached v0.0.0
	github.com/iqhive/iqkvs/driver/redis v0.0.0
)

require (
	github.com/bradfitz/gomemcache v0.0.0-20260422231931-4d751bb6e37c // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/coreos/go-semver v0.3.1 // indirect
	github.com/coreos/go-systemd/v22 v22.5.0 // indirect
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.30.0 // indirect
	github.com/redis/go-redis/v9 v9.22.0 // indirect
	github.com/redis/rueidis v1.0.77 // indirect
	go.etcd.io/etcd/api/v3 v3.6.14 // indirect
	go.etcd.io/etcd/client/pkg/v3 v3.6.14 // indirect
	go.etcd.io/etcd/client/v3 v3.6.14 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.27.0 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20260819154853-08b0e4226688 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260819154853-08b0e4226688 // indirect
	google.golang.org/grpc v1.83.2 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..

replace github.com/iqhive/iqkvs/driver/etcd v0.0.0 => ../../driver/etcd

replace github.com/iqhive/iqkvs/driver/goredis v0.0.0 => ../../driver/goredis

replace github.com/iqhive/iqkvs/driver/memcached v0.0.0 => ../../driver/memcached

replace github.com/iqhive/iqkvs/driver/redis v0.0.0 => ../../driver/redis
