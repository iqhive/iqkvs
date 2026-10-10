module github.com/iqhive/iqkvs/driver/memcached

go 1.27.0

require (
	github.com/bradfitz/gomemcache v0.0.0-20260422231931-4d751bb6e37c
	// Select the root API version for this module's release preparation.
	// The workspace supplies local modules during development. Publish only
	// after the required dependency versions are available, and verify the
	// consumer graph without workspace replacements before tagging.
	github.com/iqhive/iqkvs v0.0.0
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
