//go:build unix

package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestTheCeilingReachesAProcessThatOutlivesItsParent drives the ceiling over a
// command that leaves a process running behind it and shows that both halves
// of the arming are needed to reach it.
//
// This is the defect the first campaign left behind and nothing in this
// repository held: the ceiling killed the go command and the test binary
// underneath it went on holding the processors it had been given and the pipe
// this runner reads, so a campaign that believed it had a ceiling had none,
// and the run that proved it was a throwaway module outside the tree. The
// unarmed arm is here because a test that only showed the armed one passing
// would pass just as well on a machine where nothing needed arming.
func TestTheCeilingReachesAProcessThatOutlivesItsParent(t *testing.T) {
	const grace = 300 * time.Millisecond
	for _, arm := range []struct {
		name    string
		arm     func(cmd *exec.Cmd)
		reached bool
	}{
		{"armed", func(cmd *exec.Cmd) { underCeiling(cmd, grace) }, true},
		// The grace alone, so that the pipes are closed and this test does not
		// wait on the survivor, and nothing else: no process group and no
		// signal to one. It is the runner as it was.
		{"the grace alone", func(cmd *exec.Cmd) { cmd.WaitDelay = grace }, false},
	} {
		t.Run(arm.name, func(t *testing.T) {
			dir := t.TempDir()
			pidFile := filepath.Join(dir, "grandchild")
			ctx, cancel := context.WithTimeout(context.Background(), grace)
			defer cancel()
			// A shell that runs a process of its own in the foreground and
			// waits on it, which is the shape of go test running a benchmark
			// binary. The inner shell replaces itself with the sleeping
			// process, so the identifier it writes is the process that holds
			// the work, and the trailing command keeps the outer shell from
			// replacing itself the same way, which would leave one process
			// where the defect needs two.
			cmd := exec.CommandContext(ctx, "sh", "-c",
				"sh -c 'echo $$ > "+pidFile+"; exec sleep 600'; true")
			// Run from a directory of the test's own, so that anything the
			// signal leaves behind is cleaned up with it.
			cmd.Dir = dir
			arm.arm(cmd)
			if err := cmd.Start(); err != nil {
				t.Skipf("this machine will not start a shell for the test: %v", err)
			}
			_ = cmd.Wait()

			pid := grandchildPID(t, pidFile)
			if arm.reached != gone(pid) {
				switch {
				case arm.reached:
					t.Errorf("the ceiling left process %d running; the signal reached the shell and not the process doing the work", pid)
				default:
					t.Errorf("process %d went away without the process group or the signal to it, so this test would not notice either being dropped", pid)
				}
			}
			// Whatever the arm, nothing of this test is left running.
			_ = syscall.Kill(pid, syscall.SIGKILL)
		})
	}
}

// grandchildPID reads the process the shell left behind, waiting for the file
// because the shell writes it after starting the process and the ceiling can
// fire first.
func grandchildPID(t *testing.T, path string) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, err := os.ReadFile(path)
		if err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && pid > 0 {
				return pid
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the shell wrote no process id to %s", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// gone reports whether a process has ended, polling because a signal is
// delivered and acted on rather than taking effect at the call.
func gone(pid int) bool {
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}
