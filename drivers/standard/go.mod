module github.com/iqhive/iqkvs/drivers/standard

go 1.26.0

// Coupled base inputs; not historical public releases.
require (
	github.com/iqhive/iqkvs v0.0.0
	github.com/iqhive/iqkvs/driver/etcd v0.0.0
	github.com/iqhive/iqkvs/driver/goredis v0.0.0
	github.com/iqhive/iqkvs/driver/memcached v0.0.0
	github.com/iqhive/iqkvs/driver/redis v0.0.0
)

require (
	github.com/bradfitz/gomemcache v0.0.0-20250403213759-d7e81fcaebc2 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/coreos/go-semver v0.3.1 // indirect
	github.com/coreos/go-systemd/v22 v22.5.0 // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.26.3 // indirect
	github.com/redis/go-redis/v9 v9.17.0 // indirect
	github.com/redis/rueidis v1.0.60 // indirect
	go.etcd.io/etcd/api/v3 v3.6.6 // indirect
	go.etcd.io/etcd/client/pkg/v3 v3.6.6 // indirect
	go.etcd.io/etcd/client/v3 v3.6.6 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.27.0 // indirect
	golang.org/x/net v0.38.0 // indirect
	golang.org/x/sys v0.31.0 // indirect
	golang.org/x/text v0.23.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20250303144028-a0af3efb3deb // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20250303144028-a0af3efb3deb // indirect
	google.golang.org/grpc v1.71.1 // indirect
	google.golang.org/protobuf v1.36.5 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
