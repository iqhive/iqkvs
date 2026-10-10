module github.com/iqhive/iqkvs/driver/postgres

go 1.27.0

// Select the root API version for this module's release preparation.
// The workspace supplies local modules during development. Publish only
// after the required dependency versions are available, and verify the
// consumer graph without workspace replacements before tagging.
require (
	github.com/iqhive/iqkvs v0.0.0
	github.com/jackc/pgx/v5 v5.11.0
	github.com/lib/pq v1.12.3
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	golang.org/x/sync v0.23.0 // indirect
	golang.org/x/text v0.42.0 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
