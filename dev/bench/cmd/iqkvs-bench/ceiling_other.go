//go:build !unix

package main

import (
	"os/exec"
	"time"
)

// underCeiling arms a command so that the ceiling its context carries ends it.
//
// Where there are no process groups to signal, which among the platforms the
// CI test matrix runs on is Windows, the ceiling kills the go command
// alone, which is exec's default, and the grace closes the pipes this runner
// reads after it. That is the weaker of the two: the test binary underneath
// can outlive its parent, which is the defect ceiling_unix.go describes and
// closes. Benchmarks are run on Linux; this exists so that the package builds
// and its tests run on every platform the CI matrix tests.
func underCeiling(cmd *exec.Cmd, grace time.Duration) {
	cmd.WaitDelay = grace
}
