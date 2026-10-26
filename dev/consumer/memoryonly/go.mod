module iqkvs-consumer-memoryonly

go 1.27.0

require github.com/iqhive/iqkvs v0.0.0

// This module is a test fixture, not a release artifact: it exists so that CI
// can prove a memory-only consumer's module graph contains no network client.
// It is deliberately outside the workspace, so it needs an explicit path.
replace github.com/iqhive/iqkvs => ../../..
