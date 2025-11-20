package bbolt_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
)

// The environment variables the child process is driven by. The test binary
// re-executes itself, so the child runs exactly the code under test.
const (
	envChildPath   = "IQKVS_BBOLT_CRASH_PATH"
	envChildNoSync = "IQKVS_BBOLT_CRASH_NOSYNC"
)

// batchKeys is how many keys each batch in the child writes.
const batchKeys = 8

// TestMain lets this binary act as the child of the crash test.
func TestMain(m *testing.M) {
	if path := os.Getenv(envChildPath); path != "" {
		os.Exit(runChild(path, os.Getenv(envChildNoSync) == "1"))
	}
	os.Exit(m.Run())
}

// runChild writes batches in a loop until it is killed. Every batch writes the
// same generation number to all of its keys in one atomic batch, so a reader
// after the kill can tell a whole batch from a torn one.
func runChild(path string, noSync bool) int {
	ctx := context.Background()
	s, err := bbolt.Open(ctx, bbolt.Config{Path: path, CreateBucket: true, NoSync: noSync})
	if err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		return 1
	}
	if err := s.Set(ctx, "ready", []byte("yes")); err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		return 1
	}
	fmt.Println("ready")

	items := make([]iqkvs.SetItem, batchKeys)
	for generation := 1; ; generation++ {
		value := []byte(strconv.Itoa(generation))
		for i := range items {
			items[i] = iqkvs.SetItem{Key: "batch/" + strconv.Itoa(i), Value: value}
		}
		if err := s.AtomicSetMany(ctx, items); err != nil {
			return 1
		}
	}
}

// A store killed mid-batch must hold either the whole batch or none of it, and
// every record in the file must decode. Those are the two things a single
// writer with a copy-on-write B+tree promises, and this is where they are held
// to a process that did not get to close anything.
func TestCrashAndReopen(t *testing.T) {
	// NoSync on is excluded on purpose: bbolt's own documentation says a crash
	// with it on can corrupt the file, and a test that sometimes failed for the
	// reason the setting is documented to fail would be testing the
	// documentation.
	path := filepath.Join(t.TempDir(), "data.db")
	killChild(t, path, false)

	s, err := bbolt.Open(t.Context(), bbolt.Config{Path: path})
	if err != nil {
		t.Fatalf("reopening after a kill: %v", err)
	}
	defer s.Close()

	results, err := s.GetMany(t.Context(), batchKeysList(), nil)
	if err != nil {
		t.Fatalf("reading the batch keys after the kill: %v", err)
	}
	var first string
	for i, r := range results {
		if r.Err != nil {
			t.Fatalf("batch key %d is unreadable: %v", i, r.Err)
		}
		if !r.Found {
			t.Fatalf("batch key %d is absent after at least one batch committed", i)
		}
		switch i {
		case 0:
			first = string(r.Value)
		default:
			if string(r.Value) != first {
				t.Errorf("batch key %d holds generation %s and key 0 holds %s: a batch was torn", i, r.Value, first)
			}
		}
	}
	for _, err := range s.Scan(t.Context(), iqkvs.ScanOptions{Unbounded: true, Values: true}) {
		if err != nil {
			t.Fatalf("a record left by the kill does not decode: %v", err)
		}
	}
}

func batchKeysList() []string {
	keys := make([]string, batchKeys)
	for i := range keys {
		keys[i] = "batch/" + strconv.Itoa(i)
	}
	return keys
}

// killChild starts the child, waits for it to report that it is writing, and
// kills it with a signal it cannot handle.
func killChild(t *testing.T, path string, noSync bool) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=TestCrashAndReopen")
	nosync := "0"
	if noSync {
		nosync = "1"
	}
	cmd.Env = append(os.Environ(), envChildPath+"="+path, envChildNoSync+"="+nosync)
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
		_, _ = stdout.Read(buf)
		close(ready)
	}()
	select {
	case <-ready:
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("the child never reported that it was writing")
	}
	// Let it commit a good number of batches, so the kill lands inside one.
	time.Sleep(200 * time.Millisecond)
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatalf("waiting for the child: %v", err)
	}
}
