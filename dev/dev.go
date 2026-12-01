// Package dev is the development module for iqkvs.
//
// Everything with a third-party development, benchmark or test dependency
// lives here, so that the root module and its consumers never acquire one.
// Nothing in this module is part of the public API of iqkvs, and it is never
// tagged for release.
//
// Subdirectories:
//
//	tools/       repository checkers and generators invoked by `make verify`
//	bench/       the benchmark harness, suites, competitors and results
//	apilab/      side-by-side prototypes for the API criteria
//	experiments/ retired alternatives with their measured results
//	integration/ container-backed driver tests
//	fuzz/        campaign scripts and the cumulative fuzzing ledger
//	lincheck/    linearizability checking of recorded histories
//	release/     tag validation, compatibility manifest and release gating
//	wrappers/    the gate every wrapper constructor in the repository passes
package dev
