module iqkvs-consumer-legacycallsite

go 1.27.0

require (
	github.com/iqhive/iqkvs v0.9.3-dev.1
	github.com/iqhive/iqkvs/legacy v0.0.0
)

// This module is a test fixture, not a release artifact: it exists so that CI
// can prove the acceptance criteria item 20's first half by building an incumbent call site
// with one line changed. It is deliberately outside the workspace, so it needs
// explicit paths.
replace github.com/iqhive/iqkvs => ../../..

replace github.com/iqhive/iqkvs/legacy => ../../../legacy
