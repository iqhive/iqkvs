module github.com/iqhive/iqkvs/driver/redis

go 1.27.0

require (
	github.com/alicebob/miniredis/v2 v2.39.0
	// Select the root API version for this module's release preparation.
	// The workspace supplies local modules during development. Publish only
	// after the required dependency versions are available, and verify the
	// consumer graph without workspace replacements before tagging.
	github.com/iqhive/iqkvs v0.0.0
	github.com/redis/rueidis v1.0.77
)

require (
	github.com/yuin/gopher-lua v1.1.1 // indirect
	golang.org/x/sys v0.47.0 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
