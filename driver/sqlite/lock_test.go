package sqlite_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
)

// The environment the child process of the lock tests is driven by. The
// test binary runs itself again, so the child runs exactly the code under
// test, in a process of its own.
const (
	// envLockChild names the database the child opens.
	envLockChild = "IQKVS_SQLITE_LOCK_CHILD"
	// envLockChildHold makes the child hold the store open until it is
	// killed, rather than report and exit.
	envLockChildHold = "IQKVS_SQLITE_LOCK_CHILD_HOLD"
	// childLockTimeout is the lock timeout the child opens with.
	childLockTimeout = 200 * time.Millisecond
)

// TestMain lets this binary act as the child of the lock tests.
func TestMain(m *testing.M) {
	if path := os.Getenv(envLockChild); path != "" {
		os.Exit(lockChild(path, os.Getenv(envLockChildHold) == "1"))
	}
	os.Exit(m.Run())
}

// lockChild opens the database once and prints what happened: "opened",
// "conflict" for a refusal with ErrConflict, or the error. Holding, it keeps
// the store open, says "ready" and waits to be killed.
func lockChild(path string, hold bool) int {
	s, err := sqlite.Open(context.Background(), sqlite.Config{Path: path, LockTimeout: childLockTimeout})
	switch {
	case errors.Is(err, iqkvs.ErrConflict) && !iqkvs.IsAmbiguous(err):
		fmt.Println("conflict")
		return 0
	case err != nil:
		fmt.Println("error:", err)
		return 1
	}
	if hold {
		fmt.Println("ready")
		select {}
	}
	if err := s.Set(context.Background(), "child", []byte("wrote")); err != nil {
		fmt.Println("error:", err)
		return 1
	}
	_ = s.Close()
	fmt.Println("opened")
	return 0
}

// runLockChild runs the child to completion over path and returns the line
// it printed.
func runLockChild(t *testing.T, path string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), envLockChild+"="+path)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("the child process failed: %v: %s", err, out)
	}
	return strings.TrimSpace(string(out))
}

// TestAnotherProcessIsRefusedTheFile is item 20 across processes (the SQL driver design
// decision 12): while a store holds a file, a second process's Open of it
// waits its lock timeout and is refused with ErrConflict, definitely, and
// once the store is closed the second process opens it at once.
func TestAnotherProcessIsRefusedTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kv.db")
	s := open(t, func(c *sqlite.Config) { c.Path = path })
	if err := s.Set(t.Context(), "parent", []byte("held")); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	if got := runLockChild(t, path); got != "conflict" {
		t.Fatalf("a second process opening a file a store holds: %q, want a refusal with ErrConflict", got)
	}
	if waited := time.Since(began); waited < childLockTimeout {
		t.Errorf("the second process was refused after %v, before its lock timeout of %v", waited, childLockTimeout)
	}
	if v, found, err := s.Get(t.Context(), "parent"); err != nil || !found || string(v) != "held" {
		t.Errorf("the store after another process was refused: %q, %v, %v", v, found, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := runLockChild(t, path); got != "opened" {
		t.Fatalf("a second process opening the file after the store closed: %q", got)
	}
	again := open(t, func(c *sqlite.Config) { c.Path, c.Create = path, false })
	if v, found, err := again.Get(t.Context(), "child"); err != nil || !found || string(v) != "wrote" {
		t.Errorf("the child's write, read after it closed: %q, %v, %v", v, found, err)
	}
}

// TestAProcessThatDiesReleasesTheFile: the lock is the operating system's,
// so a process killed while it holds a file leaves no lock behind to break,
// and the next Open succeeds without waiting.
func TestAProcessThatDiesReleasesTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kv.db")
	_ = open(t, func(c *sqlite.Config) { c.Path = path }).Close()

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), envLockChild+"="+path, envLockChildHold+"=1")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, _ := bufio.NewReader(stdout).ReadString('\n')
	if strings.TrimSpace(line) != "ready" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("the holding child said %q", line)
	}
	_, err = sqlite.Open(t.Context(), sqlite.Config{Path: path, LockTimeout: 100 * time.Millisecond})
	if !errors.Is(err, iqkvs.ErrConflict) {
		t.Errorf("opening a file a live child holds: %v, want ErrConflict", err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	began := time.Now()
	s, err := sqlite.Open(t.Context(), sqlite.Config{Path: path, LockTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("opening a file whose holder was killed: %v", err)
	}
	_ = s.Close()
	if waited := time.Since(began); waited > time.Second {
		t.Errorf("opening a file whose holder was killed took %v, as if its lock outlived it", waited)
	}
}
