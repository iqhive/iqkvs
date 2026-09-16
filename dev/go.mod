module github.com/iqhive/iqkvs/dev

go 1.26.0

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
	cel.dev/expr v0.25.1 // indirect
	cloud.google.com/go v0.123.0 // indirect
	cloud.google.com/go/auth v0.20.0 // indirect
	cloud.google.com/go/auth/oauth2adapt v0.2.8 // indirect
	cloud.google.com/go/compute/metadata v0.9.0 // indirect
	cloud.google.com/go/iam v1.11.0 // indirect
	cloud.google.com/go/longrunning v1.0.0 // indirect
	cloud.google.com/go/monitoring v1.29.0 // indirect
	github.com/DataDog/zstd v1.5.7 // indirect
	github.com/GoogleCloudPlatform/opentelemetry-operations-go/detectors/gcp v1.31.0 // indirect
	github.com/GoogleCloudPlatform/opentelemetry-operations-go/exporter/metric v0.57.0 // indirect
	github.com/GoogleCloudPlatform/opentelemetry-operations-go/internal/resourcemapping v0.57.0 // indirect
	github.com/RaduBerinde/axisds v0.1.0 // indirect
	github.com/RaduBerinde/btreemap v0.0.0-20250419174037-3d62b7205d54 // indirect
	github.com/antithesishq/antithesis-sdk-go v0.6.0-default-no-op // indirect
	github.com/armon/go-metrics v0.4.1 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.4.22 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.7.22 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.8 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.11.20 // indirect
	github.com/aws/smithy-go v1.25.0 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cenkalti/backoff/v4 v4.3.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/cncf/xds/go v0.0.0-20260202195803-dba9d589def2 // indirect
	github.com/cockroachdb/crlib v0.0.0-20241112164430-1264a2edc35b // indirect
	github.com/cockroachdb/errors v1.11.3 // indirect
	github.com/cockroachdb/logtags v0.0.0-20230118201751-21c54148d20b // indirect
	github.com/cockroachdb/redact v1.1.5 // indirect
	github.com/cockroachdb/swiss v0.0.0-20260820225851-333444432258 // indirect
	github.com/cockroachdb/tokenbucket v0.0.0-20230807174530-cc333fc44b06 // indirect
	github.com/coreos/go-semver v0.3.1 // indirect
	github.com/coreos/go-systemd/v22 v22.5.0 // indirect
	github.com/davecgh/go-spew v1.1.2-0.20180830191138-d8f796af33cc // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/envoyproxy/go-control-plane/envoy v1.37.0 // indirect
	github.com/envoyproxy/protoc-gen-validate v1.3.3 // indirect
	github.com/fatih/color v1.16.0 // indirect
	github.com/felixge/httpsnoop v1.0.4 // indirect
	github.com/getsentry/sentry-go v0.27.0 // indirect
	github.com/go-jose/go-jose/v4 v4.1.4 // indirect
	github.com/go-logr/logr v1.4.3 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/go-viper/mapstructure/v2 v2.4.0 // indirect
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang-jwt/jwt/v5 v5.2.2 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/golang/snappy v1.0.0 // indirect
	github.com/google/btree v1.1.3 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/google/go-tpm v0.9.8 // indirect
	github.com/google/s2a-go v0.1.9 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/googleapis/enterprise-certificate-proxy v0.3.16 // indirect
	github.com/googleapis/gax-go/v2 v2.22.0 // indirect
	github.com/gorilla/websocket v1.4.2 // indirect
	github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus v1.0.1 // indirect
	github.com/grpc-ecosystem/go-grpc-middleware/v2 v2.1.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.27.2 // indirect
	github.com/hashicorp/errwrap v1.1.0 // indirect
	github.com/hashicorp/go-cleanhttp v0.5.2 // indirect
	github.com/hashicorp/go-hclog v1.5.0 // indirect
	github.com/hashicorp/go-immutable-radix v1.3.1 // indirect
	github.com/hashicorp/go-multierror v1.1.1 // indirect
	github.com/hashicorp/go-rootcerts v1.0.2 // indirect
	github.com/hashicorp/golang-lru v0.5.4 // indirect
	github.com/hashicorp/serf v0.10.1 // indirect
	github.com/jonboulle/clockwork v0.5.0 // indirect
	github.com/klauspost/compress v1.18.5 // indirect
	github.com/kr/pretty v0.3.1 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/mattn/go-colorable v0.1.13 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/minio/highwayhash v1.0.4-0.20251030100505-070ab1a87a76 // indirect
	github.com/minio/minlz v1.0.1-0.20250507153514-87eb42fe8882 // indirect
	github.com/mitchellh/go-homedir v1.1.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/nats-io/jwt/v2 v2.8.1 // indirect
	github.com/nats-io/nkeys v0.4.15 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/planetscale/vtprotobuf v0.6.1-0.20240319094008-0393e58bdf10 // indirect
	github.com/pmezard/go-difflib v1.0.1-0.20181226105442-5d4384ee4fb2 // indirect
	github.com/prometheus/client_model v0.6.2 // indirect
	github.com/prometheus/common v0.66.1 // indirect
	github.com/prometheus/procfs v0.16.1 // indirect
	github.com/rogpeppe/go-internal v1.14.1 // indirect
	github.com/sirupsen/logrus v1.9.3 // indirect
	github.com/soheilhy/cmux v0.1.5 // indirect
	github.com/spf13/pflag v1.0.6 // indirect
	github.com/spiffe/go-spiffe/v2 v2.6.0 // indirect
	github.com/stretchr/testify v1.11.1 // indirect
	github.com/tmc/grpc-websocket-proxy v0.0.0-20201229170055-e5319fda7802 // indirect
	github.com/vmihailenco/tagparser/v2 v2.0.0 // indirect
	github.com/xiang90/probing v0.0.0-20190116061207-43a291ad63a2 // indirect
	github.com/yuin/gopher-lua v1.1.1 // indirect
	go.etcd.io/etcd/api/v3 v3.6.6 // indirect
	go.etcd.io/etcd/client/pkg/v3 v3.6.6 // indirect
	go.etcd.io/etcd/pkg/v3 v3.6.6 // indirect
	go.etcd.io/raft/v3 v3.6.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.1 // indirect
	go.opentelemetry.io/contrib/detectors/gcp v1.42.0 // indirect
	go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc v0.68.0 // indirect
	go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp v0.67.0 // indirect
	go.opentelemetry.io/otel v1.44.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.34.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.34.0 // indirect
	go.opentelemetry.io/otel/sdk v1.44.0 // indirect
	go.opentelemetry.io/otel/sdk/metric v1.44.0 // indirect
	go.opentelemetry.io/proto/otlp v1.9.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.yaml.in/yaml/v2 v2.4.2 // indirect
	golang.org/x/crypto v0.51.0 // indirect
	golang.org/x/net v0.55.0 // indirect
	golang.org/x/oauth2 v0.36.0 // indirect
	golang.org/x/sync v0.20.0 // indirect
	golang.org/x/sys v0.45.0 // indirect
	golang.org/x/text v0.37.0 // indirect
	golang.org/x/time v0.15.0 // indirect
	golang.org/x/tools v0.44.0 // indirect
	google.golang.org/genproto v0.0.0-20260519071638-aa98bba5eb94 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20260526163538-3dc84a4a5aaa // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260526163538-3dc84a4a5aaa // indirect
	gopkg.in/natefinch/lumberjack.v2 v2.2.1 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	rsc.io/binaryregexp v0.2.0 // indirect
	sigs.k8s.io/json v0.0.0-20211020170558-c049b76a60c6 // indirect
	sigs.k8s.io/yaml v1.4.0 // indirect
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
)

replace github.com/iqhive/iqkvs/driver/goredis => ../driver/goredis

require (
	github.com/iqhive/iqkvs/driver/etcd v0.0.0
	go.etcd.io/etcd/client/v3 v3.6.6
	go.etcd.io/etcd/server/v3 v3.6.6
	go.uber.org/zap v1.27.0
	google.golang.org/grpc v1.81.1
)

replace github.com/iqhive/iqkvs/driver/etcd => ../driver/etcd

require (
	cloud.google.com/go/bigtable v1.50.0
	github.com/VictoriaMetrics/fastcache v1.13.3
	github.com/allegro/bigcache/v3 v3.1.0
	github.com/anishathalye/porcupine v1.3.0
	github.com/aws/aws-sdk-go-v2 v1.41.6
	github.com/aws/aws-sdk-go-v2/credentials v1.19.15
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.57.0
	github.com/cockroachdb/pebble/v2 v2.1.7
	github.com/coocood/freecache v1.2.7
	github.com/hashicorp/consul/api v1.33.4
	github.com/iqhive/iqkvs/codec/msgpack v0.0.0
	github.com/iqhive/iqkvs/codec/proto v0.0.0
	github.com/iqhive/iqkvs/driver/bigtable v0.0.0
	github.com/iqhive/iqkvs/driver/consul v0.0.0
	github.com/iqhive/iqkvs/driver/dynamodb v0.0.0
	github.com/iqhive/iqkvs/driver/nats v0.0.0
	github.com/iqhive/iqkvs/driver/pebble v0.0.0
	github.com/iqhive/iqkvs/legacy v0.0.0
	github.com/iqhive/iqkvs/middleware/breaker v0.0.0
	github.com/iqhive/iqkvs/middleware/failover v0.0.0
	github.com/iqhive/iqkvs/middleware/loader v0.0.0
	github.com/iqhive/iqkvs/middleware/mirror v0.0.0
	github.com/iqhive/iqkvs/middleware/otel v0.0.0
	github.com/iqhive/iqkvs/middleware/prometheus v0.0.0
	github.com/iqhive/iqkvs/middleware/retry v0.0.0
	github.com/iqhive/iqkvs/middleware/sharded v0.0.0
	github.com/iqhive/iqkvs/middleware/slog v0.0.0
	github.com/iqhive/iqkvs/middleware/tiered v0.0.0
	github.com/iqhive/iqkvs/middleware/validate v0.0.0
	github.com/jellydator/ttlcache/v3 v3.4.0
	github.com/maypok86/otter/v2 v2.3.0
	github.com/nats-io/nats-server/v2 v2.12.6
	github.com/nats-io/nats.go v1.51.0
	github.com/prometheus/client_golang v1.23.2
	github.com/puzpuzpuz/xsync/v4 v4.5.0
	github.com/vmihailenco/msgpack/v5 v5.4.1
	go.opentelemetry.io/otel/metric v1.44.0
	go.opentelemetry.io/otel/trace v1.44.0
	golang.org/x/exp v0.0.0-20250808145144-a408d31f581a
	google.golang.org/api v0.283.0
	google.golang.org/protobuf v1.36.11
)

replace github.com/iqhive/iqkvs/driver/pebble => ../driver/pebble

replace github.com/iqhive/iqkvs/driver/bigtable => ../driver/bigtable

replace github.com/iqhive/iqkvs/driver/dynamodb => ../driver/dynamodb

replace github.com/iqhive/iqkvs/driver/consul => ../driver/consul

replace github.com/iqhive/iqkvs/driver/nats => ../driver/nats

replace github.com/iqhive/iqkvs/codec/msgpack => ../codec/msgpack

replace github.com/iqhive/iqkvs/codec/proto => ../codec/proto

replace github.com/iqhive/iqkvs/legacy => ../legacy

replace github.com/iqhive/iqkvs/middleware/breaker => ../middleware/breaker

replace github.com/iqhive/iqkvs/middleware/failover => ../middleware/failover

replace github.com/iqhive/iqkvs/middleware/loader => ../middleware/loader

replace github.com/iqhive/iqkvs/middleware/mirror => ../middleware/mirror

replace github.com/iqhive/iqkvs/middleware/otel => ../middleware/otel

replace github.com/iqhive/iqkvs/middleware/prometheus => ../middleware/prometheus

replace github.com/iqhive/iqkvs/middleware/retry => ../middleware/retry

replace github.com/iqhive/iqkvs/middleware/sharded => ../middleware/sharded

replace github.com/iqhive/iqkvs/middleware/slog => ../middleware/slog

replace github.com/iqhive/iqkvs/middleware/tiered => ../middleware/tiered

replace github.com/iqhive/iqkvs/middleware/validate => ../middleware/validate
