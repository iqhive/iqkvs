package kvtest_test

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/testutil"
)

// The runtime opens the two descriptors its poller uses, an epoll instance and
// an eventfd on Linux, the first time the process arms a timer, and keeps them
// for the life of the process. Under go test the first timer is usually the
// test binary's own timeout, armed before any test runs. With -timeout 0 there
// is none, and a report run on its own, as a driver author runs one check to
// see why it failed, arms its first timer inside the leak check, which then
// counted the poller's descriptors as the store's and failed the fake, a store
// that holds no descriptor at all.
//
// The child is this binary with no timeout, running that one check over the
// fake and nothing else, so that the check's timer is the first the process
// arms. It is verbose, so that a child whose selection matched nothing, which
// passes too, is told from one in which the check ran and passed.
//
// Having no timeout, a child whose check hangs would run for ever: this
// process's own timeout panics without cancelling t.Context, and the child
// outlives it. So this process stops the child a little before its own
// deadline, and fails.
func TestTheLeakCheckCountsNothingTheRuntimeOpensForItself(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the leak check counts descriptors on Linux only")
	}
	const check = "TestDriverReportOverTheFake/Item03/CloseWithOperationsInFlight"
	args := append(teethChildArgs(os.Args[1:]),
		"-test.run=^TestDriverReportOverTheFake$/^Item03$/^CloseWithOperationsInFlight$",
		"-test.timeout=0", "-test.v=true")
	ctx := testutil.CleanupContext(t)
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-min(5*time.Second, time.Until(deadline)/10)))
		defer cancel()
	}
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("the child running the leak check over the fake was still running near this process's deadline, "+
			"so it was stopped: %v\n%s", err, tail(string(out), 20))
	}
	if err != nil {
		t.Fatalf("the leak check failed the fake, which holds no descriptor, in a process whose first timer was the check's own: %v\n%s",
			err, tail(string(out), 20))
	}
	if !strings.Contains(string(out), "--- PASS: "+check+" ") {
		t.Fatalf("the child passed without running %s, so the leak check was not tried:\n%s", check, tail(string(out), 20))
	}
}
