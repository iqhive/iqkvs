package pebble_test

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
)

// The environment variables the child process is driven by. The test binary
// re-executes itself, so the child runs exactly the code under test.
const (
	envChildPath   = "IQKVS_PEBBLE_CRASH_DIR"
	envChildNoSync = "IQKVS_PEBBLE_CRASH_NOSYNC"
)

// batchKeys is how many keys each batch in the child writes.
const batchKeys = 8

// TestMain lets this binary act as the child of the crash test, and as the
// holder TestASecondProcessIsRefused opens a directory against.
func TestMain(m *testing.M) {
	if path := os.Getenv(envChildPath); path != "" {
		os.Exit(runChild(path, os.Getenv(envChildNoSync) == "1"))
	}
	if dir := os.Getenv(envHolderDir); dir != "" {
		os.Exit(runHolder(dir))
	}
	os.Exit(m.Run())
}

// runChild writes batches in a loop until it is killed. Every batch writes the
// same generation number to all of its keys in one atomic batch, so a reader
// after the kill can tell a whole batch from a torn one.
func runChild(path string, noSync bool) int {
	ctx := context.Background()
	s, err := pebble.Open(ctx, pebble.Config{Dir: path, NoSync: noSync})
	if err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		return 1
	}
	// The first life of "life": created, its version read, and deleted, so
	// the parent can write the key again after the kill and check that its
	// second life is not mistaken for this one.
	if err := s.Set(ctx, "life", []byte("first")); err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		return 1
	}
	first, _, err := s.GetVersioned(ctx, "life")
	if err == nil {
		err = s.Delete(ctx, "life")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "child:", err)
		return 1
	}
	fmt.Println(hex.EncodeToString(first.Version.Token))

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
// every record in it must decode. A batch is one write-ahead log record, so
// that is what Pebble promises, and this is where it is held to a process that
// did not get to close anything.
//
// NoSync is tested as well as the default here, which bbolt's crash test does
// not do: a killed process leaves what it wrote in the operating system's
// buffers, so an unsynced log survives a process kill and loses only to a
// machine that stops. Only the second is what NoSync gives up.
func TestCrashAndReopen(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		t.Run(fmt.Sprintf("NoSync=%v", noSync), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			firstLife := killChild(t, path, noSync)

			s, err := pebble.Open(t.Context(), pebble.Config{Dir: path})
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
			// The kill landed inside a reserved block of births. A key
			// created now must not be given one the child already used,
			// which it would be if the reservation were not written
			// before the first birth in it was handed out.
			if err := s.Set(t.Context(), "life", []byte("second")); err != nil {
				t.Fatalf("writing after the kill: %v", err)
			}
			old := iqkvs.Version{Driver: "pebble", Token: firstLife}
			swapped, _, err := s.CompareAndSwap(t.Context(), "life", old, []byte("third"), iqkvs.WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if swapped {
				t.Error("a token from before the kill matched a key written after it")
			}
		})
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
// kills it with a signal it cannot handle. It returns the token the child
// reported.
func killChild(t *testing.T, path string, noSync bool) []byte {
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
	line := make(chan string, 1)
	go func() {
		text, _ := bufio.NewReader(stdout).ReadString('\n')
		line <- strings.TrimSpace(text)
	}()
	var token []byte
	select {
	case text := <-line:
		token, err = hex.DecodeString(text)
		if err != nil || len(token) == 0 {
			_ = cmd.Process.Kill()
			t.Fatalf("the child reported %q rather than a token", text)
		}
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
	return token
}
