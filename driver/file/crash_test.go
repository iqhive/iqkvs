package file_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// The environment variables the child process is driven by. A test binary
// re-executes itself rather than building a second program, so the child runs
// exactly the code under test.
const (
	envChildDir  = "IQKVS_FILE_CRASH_DIR"
	envChildSync = "IQKVS_FILE_CRASH_SYNC"
)

// TestMain lets this binary act as the child of the crash test.
func TestMain(m *testing.M) {
	if dir := os.Getenv(envChildDir); dir != "" {
		os.Exit(runChild(dir, os.Getenv(envChildSync) == "1"))
	}
	os.Exit(m.Run())
}

// runChild writes continuously to a store and waits to be killed.
//
// It writes two keys in a loop: one whose value is always the same, so that a
// reader knows what it should find, and one whose value grows, so that a kill
// lands in the middle of a write of a size worth interrupting.
func runChild(dir string, sync bool) int {
	ctx := context.Background()
	s, err := file.Open(ctx, file.Config{Dir: dir, Sync: &sync})
	if err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		return 1
	}

	// Tell the parent the store is open and writing.
	if err := s.Set(ctx, "ready", []byte("yes")); err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		return 1
	}
	fmt.Println("ready")

	big := strings.Repeat("x", 1<<16)
	for i := 0; ; i++ {
		if err := s.Set(ctx, "stable", []byte("the value that never changes")); err != nil {
			return 1
		}
		if err := s.Set(ctx, "churning", []byte(big+strconv.Itoa(i))); err != nil {
			return 1
		}
	}
}

// A store killed mid-write must leave every readable value complete. That is
// the property the temporary file and the rename buy, and it is the only thing
// this driver promises about a crash.
func TestCrashAndReopen(t *testing.T) {
	if _, err := os.Stat("/proc/self"); err != nil && os.Getenv("CI") == "" {
		t.Skip("the crash test needs a process this test can signal")
	}
	for _, syncing := range []bool{true, false} {
		t.Run(fmt.Sprintf("sync=%v", syncing), func(t *testing.T) {
			dir := t.TempDir()
			killChild(t, dir, syncing)

			// Where the lock is the kernel's, it was released when the process
			// holding it ended, so reopening must work without any
			// intervention. Where it is a file whose existence is the lock,
			// the kill left the file behind and the store must refuse to open
			// until the caller says nothing else is running, which is what
			// BreakStaleLock is documented to be for. Either way the kill is
			// followed by an open, and what that open finds is the point.
			cfg := file.Config{Dir: dir}
			if !theKernelReleasesTheLock {
				_, err := file.Open(testutil.CleanupContext(t), cfg)
				if !errors.Is(err, iqkvs.ErrConflict) {
					t.Fatalf("reopening after a kill without breaking the stale lock gave %v, want a conflict", err)
				}
				cfg.BreakStaleLock = true
			}
			s, err := file.Open(testutil.CleanupContext(t), cfg)
			if err != nil {
				t.Fatalf("reopening after a kill: %v", err)
			}
			defer s.Close()

			value, found, err := s.Get(testutil.CleanupContext(t), "stable")
			if err != nil {
				t.Fatalf("the key written before the kill is unreadable: %v", err)
			}
			if !found || string(value) != "the value that never changes" {
				t.Errorf("stable = %q, %v", value, found)
			}

			// The interrupted key is either wholly there or wholly absent, and
			// if it is there it decodes: a half-written value would fail the
			// checksum.
			churning, found, err := s.Get(testutil.CleanupContext(t), "churning")
			if err != nil {
				t.Errorf("the interrupted key is neither absent nor complete: %v", err)
			}
			if found && len(churning) < 1<<16 {
				t.Errorf("the interrupted key is %d bytes; a partial write survived", len(churning))
			}

			// Nothing in the directory is unreadable, which is the same claim
			// made over the whole store rather than two keys.
			n := 0
			for _, err := range s.Scan(testutil.CleanupContext(t), iqkvs.ScanOptions{Unbounded: true, Values: true}) {
				if err != nil {
					t.Fatalf("a file left by the kill does not decode: %v", err)
				}
				n++
			}
			if n < 2 {
				t.Errorf("the reopened store holds %d entries, want at least the two written", n)
			}
		})
	}
}

// killChild starts the child, waits for it to say it is writing, and kills it
// with a signal it cannot handle.
func killChild(t *testing.T, dir string, syncing bool) {
	t.Helper()

	cmd := exec.Command(os.Args[0], "-test.run=TestCrashAndReopen")
	cmd.Env = append(os.Environ(),
		envChildDir+"="+dir,
		envChildSync+"="+boolDigit(syncing))

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	ready := make(chan struct{})
	go func() {
		buf := make([]byte, 5)
		if _, err := stdout.Read(buf); err == nil {
			close(ready)
			return
		}
		close(ready)
	}()

	select {
	case <-ready:
	case <-time.After(30 * time.Second):
		cmd.Process.Kill()
		t.Fatal("the child never reported that it was writing")
	}

	// Let it get well into the loop, so the kill lands mid-write rather than
	// between operations.
	time.Sleep(150 * time.Millisecond)

	// SIGKILL, because a signal the child could handle would let it close the
	// store tidily, which is the case this test is not about.
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatalf("waiting for the child: %v", err)
	}
}

func boolDigit(b bool) string {
	if b {
		return "1"
	}
	return "0"
}
