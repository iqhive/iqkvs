//go:build unix

package main

import (
	"os/exec"
	"syscall"
	"time"
)

// underCeiling arms a command so that the ceiling its context carries reaches
// the process doing the work and not only the process that started it.
//
// The signal goes to a process group of this run's own, and not to the go
// command alone, because the process that is running away is the test binary
// and the go command is only its parent. A signal delivered to the parent
// leaves the benchmark holding the processors it was given and the pipe this
// runner is reading, so the ceiling would end the runner and not the run: the
// first attempt at this killed the go command at the ceiling and the benchmark
// underneath it ran to its own end regardless.
//
// The quit signal rather than a kill, because a benchmark that has run away is
// one somebody has to diagnose and the runtime answers this one by dumping
// every goroutine's stack to the standard error this run is already writing
// to. The grace is what turns the request into a guarantee: a process that
// does not go away after it is exactly what the ceiling exists for, and after
// that long it is killed and its pipes are closed whatever it is doing.
//
// It is a function of its own because it is the ceiling: a test drives it over
// a process that outlives its parent and shows that both halves are needed,
// which is not something the suite timeout can be made to demonstrate in a
// test that anybody would wait for.
func underCeiling(cmd *exec.Cmd, grace time.Duration) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGQUIT) }
	cmd.WaitDelay = grace
}
