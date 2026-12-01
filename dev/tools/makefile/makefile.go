// Package makefile holds tests that run the repository's Makefile with their
// own test binary standing in for the go command, so that what a recipe does
// around the commands it runs can be checked without running them: which
// modules and tag sets it runs them over, what it passes them, what it prints
// and how it ends when some of them fail.
//
// The recipes are bash, run by GNU make 3.82 or later, so the tests skip with
// that reason where either is missing.
package makefile
