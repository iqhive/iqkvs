module github.com/iqhive/iqkvs/driver/sqlite

go 1.27.0

// Select the root API version for this module's release preparation.
// The workspace supplies local modules during development. Publish only
// after the required dependency versions are available, and verify the
// consumer graph without workspace replacements before tagging.
//
// ncruces/go-sqlite3 is pinned exactly: it is pre-1.0, and each release is
// reviewed against the golden statements and the bump checklist in doc.go
// before this line moves.
require (
	github.com/iqhive/iqkvs v0.0.0
	github.com/ncruces/go-sqlite3 v0.35.6
)

require (
	github.com/ncruces/go-sqlite3-wasm/v6 v6.3.35304 // indirect
	github.com/ncruces/julianday v1.0.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
)

replace github.com/iqhive/iqkvs v0.0.0 => ../..
