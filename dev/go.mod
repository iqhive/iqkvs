module github.com/iqhive/iqkvs/dev

go 1.27.0

// Keep the workspace on the same gRPC release as the published modules.
// Minimal version selection includes every workspace member, so a newer
// development-only requirement would change the transport used in tests.
// Review the API and gRPC pins together when updating the client modules.
require (
	cloud.google.com/go/bigtable v1.57.0
	cloud.google.com/go/firestore v1.26.0
	github.com/VictoriaMetrics/fastcache v1.13.3
	github.com/alicebob/miniredis/v2 v2.41.0
	github.com/allegro/bigcache/v3 v3.2.0
	github.com/anishathalye/porcupine v1.3.1
	github.com/aws/aws-sdk-go-v2 v1.48.2
	github.com/aws/aws-sdk-go-v2/credentials v1.21.5
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.69.0
	github.com/bradfitz/gomemcache v0.0.0-20260422231931-4d751bb6e37c
	github.com/cockroachdb/pebble/v2 v2.1.7
	github.com/coocood/freecache v1.2.7
	github.com/hashicorp/consul/api v1.34.4
	github.com/iqhive/iqkvs v0.9.3-dev.1
	github.com/iqhive/iqkvs/codec/msgpack v0.9.3-dev.1
	github.com/iqhive/iqkvs/codec/proto v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/bbolt v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/bigtable v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/consul v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/dynamodb v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/etcd v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/firestore v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/goredis v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/memcached v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/nats v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/pebble v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/redis v0.9.3-dev.1
	github.com/iqhive/iqkvs/driver/sqlite v0.9.3-dev.1
	github.com/iqhive/iqkvs/legacy v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/breaker v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/failover v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/loader v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/mirror v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/otel v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/prometheus v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/retry v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/sharded v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/slog v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/tiered v0.9.3-dev.1
	github.com/iqhive/iqkvs/middleware/validate v0.9.3-dev.1
	github.com/jellydator/ttlcache/v3 v3.4.1
	github.com/maypok86/otter/v2 v2.3.0
	github.com/nats-io/nats-server/v2 v2.15.0
	github.com/nats-io/nats.go v1.54.0
	github.com/prometheus/client_golang v1.25.0
	github.com/puzpuzpuz/xsync/v4 v4.5.0
	github.com/redis/go-redis/v9 v9.22.0
	github.com/redis/rueidis v1.0.77
	github.com/vmihailenco/msgpack/v5 v5.4.1
	go.etcd.io/bbolt v1.5.0
	go.etcd.io/etcd/client/v3 v3.6.14
	go.etcd.io/etcd/server/v3 v3.6.14
	go.opentelemetry.io/otel/metric v1.47.0
	go.opentelemetry.io/otel/trace v1.47.0
	go.uber.org/zap v1.28.0
	golang.org/x/exp v0.0.0-20260218203240-3dfff04db8fa
	google.golang.org/api v0.298.0
	google.golang.org/grpc v1.85.0
	google.golang.org/protobuf v1.36.12
)

require (
	cel.dev/expr v0.25.3 // indirect
	cloud.google.com/go v0.123.0 // indirect
	cloud.google.com/go/auth v0.23.3 // indirect
	cloud.google.com/go/auth/oauth2adapt v0.2.8 // indirect
	cloud.google.com/go/compute/metadata v0.9.1 // indirect
	cloud.google.com/go/iam v1.12.0 // indirect
	cloud.google.com/go/longrunning v1.2.0 // indirect
	cloud.google.com/go/monitoring v1.30.0 // indirect
	github.com/DataDog/zstd v1.5.7 // indirect
	github.com/GoogleCloudPlatform/opentelemetry-operations-go/detectors/gcp v1.35.0 // indirect
	github.com/GoogleCloudPlatform/opentelemetry-operations-go/exporter/metric v0.57.0 // indirect
	github.com/GoogleCloudPlatform/opentelemetry-operations-go/internal/resourcemapping v0.57.0 // indirect
	github.com/RaduBerinde/axisds v0.1.0 // indirect
	github.com/RaduBerinde/btreemap v0.0.0-20250419174037-3d62b7205d54 // indirect
	github.com/antithesishq/antithesis-sdk-go v0.8.0-default-no-op // indirect
	github.com/armon/go-metrics v0.4.1 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.14 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.14 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.27 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.4 // indirect
	github.com/aws/smithy-go v1.28.11 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cenkalti/backoff/v5 v5.0.3 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/cncf/xds/go v0.0.0-20260202195803-dba9d589def2 // indirect
	github.com/cockroachdb/crlib v0.0.0-20241112164430-1264a2edc35b // indirect
	github.com/cockroachdb/errors v1.11.3 // indirect
	github.com/cockroachdb/logtags v0.0.0-20230118201751-21c54148d20b // indirect
	github.com/cockroachdb/redact v1.1.5 // indirect
	github.com/cockroachdb/swiss v0.0.0-20260820225851-333444432258 // indirect
	github.com/cockroachdb/tokenbucket v0.0.0-20230807174530-cc333fc44b06 // indirect
	github.com/coreos/go-semver v0.3.1 // indirect
	github.com/coreos/go-systemd/v22 v22.7.0 // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/envoyproxy/go-control-plane/envoy v1.39.1-0.20260819172001-e6e3fd93e4be // indirect
	github.com/envoyproxy/protoc-gen-validate v1.3.3 // indirect
	github.com/fatih/color v1.19.0 // indirect
	github.com/felixge/httpsnoop v1.1.0 // indirect
	github.com/getsentry/sentry-go v0.27.0 // indirect
	github.com/go-jose/go-jose/v4 v4.1.4 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/go-viper/mapstructure/v2 v2.5.0 // indirect
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang-jwt/jwt/v5 v5.3.1 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/golang/snappy v1.0.0 // indirect
	github.com/google/btree v1.1.3 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/google/go-tpm v0.9.8 // indirect
	github.com/google/s2a-go v0.1.10 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/googleapis/enterprise-certificate-proxy v0.3.22 // indirect
	github.com/googleapis/gax-go/v2 v2.24.1 // indirect
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus v1.1.0 // indirect
	github.com/grpc-ecosystem/go-grpc-middleware/v2 v2.3.3 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.30.0 // indirect
	github.com/hashicorp/errwrap v1.1.0 // indirect
	github.com/hashicorp/go-cleanhttp v0.5.2 // indirect
	github.com/hashicorp/go-hclog v1.6.3 // indirect
	github.com/hashicorp/go-immutable-radix v1.3.1 // indirect
	github.com/hashicorp/go-metrics v0.6.0 // indirect
	github.com/hashicorp/go-multierror v1.1.1 // indirect
	github.com/hashicorp/go-rootcerts v1.0.2 // indirect
	github.com/hashicorp/golang-lru v1.0.2 // indirect
	github.com/hashicorp/serf v0.10.4 // indirect
	github.com/jonboulle/clockwork v0.5.0 // indirect
	github.com/klauspost/compress v1.20.1 // indirect
	github.com/kr/pretty v0.3.1 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.22 // indirect
	github.com/minio/highwayhash v1.0.4 // indirect
	github.com/minio/minlz v1.0.1-0.20250507153514-87eb42fe8882 // indirect
	github.com/mitchellh/go-homedir v1.1.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/nats-io/jwt/v2 v2.8.2 // indirect
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/ncruces/go-sqlite3 v0.35.6 // indirect
	github.com/ncruces/go-sqlite3-wasm/v6 v6.3.35304 // indirect
	github.com/ncruces/julianday v1.0.0 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/planetscale/vtprotobuf v0.6.1-0.20240319094008-0393e58bdf10 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.72.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	github.com/rogpeppe/go-internal v1.14.1 // indirect
	github.com/sirupsen/logrus v1.9.4 // indirect
	github.com/soheilhy/cmux v0.1.5 // indirect
	github.com/spf13/pflag v1.0.10 // indirect
	github.com/spiffe/go-spiffe/v2 v2.8.1 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	github.com/tmc/grpc-websocket-proxy v0.0.0-20220101234140-673ab2c3ae75 // indirect
	github.com/vmihailenco/tagparser/v2 v2.0.0 // indirect
	github.com/xiang90/probing v0.0.0-20221125231312-a49e3df8f510 // indirect
	github.com/yuin/gopher-lua v1.1.1 // indirect
	go.etcd.io/etcd/api/v3 v3.6.14 // indirect
	go.etcd.io/etcd/client/pkg/v3 v3.6.14 // indirect
	go.etcd.io/etcd/pkg/v3 v3.6.14 // indirect
	go.etcd.io/raft/v3 v3.6.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.1 // indirect
	go.opentelemetry.io/contrib/detectors/gcp v1.45.0 // indirect
	go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc v0.70.0 // indirect
	go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp v0.70.0 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.46.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.46.0 // indirect
	go.opentelemetry.io/otel/log v1.47.0 // indirect
	go.opentelemetry.io/otel/sdk v1.46.0 // indirect
	go.opentelemetry.io/otel/sdk/metric v1.46.0 // indirect
	go.opentelemetry.io/proto/otlp v1.11.0 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.yaml.in/yaml/v2 v2.4.4 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/oauth2 v0.37.0 // indirect
	golang.org/x/sync v0.23.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	golang.org/x/tools v0.50.0 // indirect
	google.golang.org/genproto v0.0.0-20260715232425-e75dac1f907d // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20260819154853-08b0e4226688 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	gopkg.in/natefinch/lumberjack.v2 v2.2.1 // indirect
	rsc.io/binaryregexp v0.2.0 // indirect
	sigs.k8s.io/json v0.0.0-20211020170558-c049b76a60c6 // indirect
	sigs.k8s.io/yaml v1.6.0 // indirect
)

// The development module is never tagged and never published, so the rule that
// nested modules resolve the root by version does not apply to it: there is no
// consumer for whom this replacement could be wrong. It is here because the
// tools are tested against the API they generate for, and without it every
// GOWORK=off check would need a pushed tag before the tool that produces the
// tag's contents could be tested.
replace github.com/iqhive/iqkvs => ../

// The driver modules are replaced for the same reason and one of their own. A
// driver is tagged independently and a version here would pin the benchmark to
// whichever tag existed when it was written, so the cells of B-MC-01 would
// measure a driver other than the one in this tree, which is the only driver a
// campaign run from this tree can be evidence about.
replace (
	github.com/iqhive/iqkvs/driver/bbolt => ../driver/bbolt
	github.com/iqhive/iqkvs/driver/bigtable => ../driver/bigtable
	github.com/iqhive/iqkvs/driver/consul => ../driver/consul
	github.com/iqhive/iqkvs/driver/dynamodb => ../driver/dynamodb
	github.com/iqhive/iqkvs/driver/etcd => ../driver/etcd
	github.com/iqhive/iqkvs/driver/firestore => ../driver/firestore
	github.com/iqhive/iqkvs/driver/goredis => ../driver/goredis
	github.com/iqhive/iqkvs/driver/memcached => ../driver/memcached
	github.com/iqhive/iqkvs/driver/nats => ../driver/nats
	github.com/iqhive/iqkvs/driver/pebble => ../driver/pebble
	github.com/iqhive/iqkvs/driver/redis => ../driver/redis
	github.com/iqhive/iqkvs/driver/sqlite => ../driver/sqlite
)

// The two codec modules the codec suite measures are replaced for the reason
// the drivers are. B-CD-01 compares the two shapes of criterion 6 in the encodings
// section 24 names, two of which are third-party and so are modules, and a
// version here would have the suite measure whichever tag existed when the line
// was written rather than the code in this tree.
replace (
	github.com/iqhive/iqkvs/codec/msgpack => ../codec/msgpack
	github.com/iqhive/iqkvs/codec/proto => ../codec/proto
)

// The two middleware modules are replaced for the reason the drivers are: the
// wrapper gate in dev/wrappers runs the conformance suite over the wrapper in
// this tree, and a version here would have it certify whichever tag happened
// to exist when the line was written.
replace (
	github.com/iqhive/iqkvs/middleware/breaker => ../middleware/breaker
	github.com/iqhive/iqkvs/middleware/failover => ../middleware/failover
	github.com/iqhive/iqkvs/middleware/loader => ../middleware/loader
	github.com/iqhive/iqkvs/middleware/mirror => ../middleware/mirror
	github.com/iqhive/iqkvs/middleware/otel => ../middleware/otel
	github.com/iqhive/iqkvs/middleware/prometheus => ../middleware/prometheus
	github.com/iqhive/iqkvs/middleware/retry => ../middleware/retry
	github.com/iqhive/iqkvs/middleware/sharded => ../middleware/sharded
	github.com/iqhive/iqkvs/middleware/slog => ../middleware/slog
	github.com/iqhive/iqkvs/middleware/tiered => ../middleware/tiered
	github.com/iqhive/iqkvs/middleware/validate => ../middleware/validate
)

// The legacy module is replaced for the reason the drivers are: the ported
// Bigtable arm of the incumbent's own test suite in dev/legacyport runs
// through the adapter in this tree, and a version here would have it certify
// whichever tag existed when the line was written.
replace github.com/iqhive/iqkvs/legacy => ../legacy
