module github.com/iqhive/iqkvs/middleware/prometheus

go 1.27.0

// Select the root API version for this module's release preparation.
// The workspace supplies local modules during development. Publish only
// after the required dependency versions are available, and verify the
// consumer graph without workspace replacements before tagging.
require (
	github.com/iqhive/iqkvs v0.0.0
	github.com/prometheus/client_golang v1.24.1
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/prometheus/client_model v0.6.2 // indirect
	github.com/prometheus/common v0.70.1 // indirect
	github.com/prometheus/procfs v0.21.1 // indirect
	golang.org/x/sys v0.47.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
