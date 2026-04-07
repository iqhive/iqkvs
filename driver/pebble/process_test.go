package pebble_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
)

// envHolderDir names the directory a holder child opens and keeps open until
// its standard input closes.
const envHolderDir = "IQKVS_PEBBLE_HOLD_DIR"

// runHolder is the child of TestASecondProcessIsRefused: it opens the store,
// says so, and holds it until the parent closes its input.
func runHolder(dir string) int {
	s, err := pebble.Open(context.Background(), pebble.Config{Dir: dir})
	if err != nil {
		fmt.Fprintln(os.Stderr, "holder:", err)
		return 1
	}
	fmt.Println("held")
	_, _ = io.Copy(io.Discard, os.Stdin)
	if err := s.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "holder:", err)
		return 1
	}
	return 0
}

// TestASecondProcessIsRefused is the promise in the package documentation that
// a second process opening a directory one already holds is refused with
// ErrConflict. TestSecondOpenIsRefused asks from the process that holds it,
// which Pebble refuses itself before the system is asked; this asks from
// another process, which only the system's lock refuses. That refusal was read
// as unavailable on every platform, because it was recognised by a word it
// does not contain, and no test asked from a second process.
func TestASecondProcessIsRefused(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), envHolderDir+"="+dir)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = stdin.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("the holder: %v\n%s", err, stderr.String())
		}
	}()

	line := make(chan string, 1)
	go func() {
		text, _ := bufio.NewReader(stdout).ReadString('\n')
		line <- strings.TrimSpace(text)
	}()
	select {
	case text := <-line:
		if text != "held" {
			t.Fatalf("the holder said %q rather than that it held the directory\n%s", text, stderr.String())
		}
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("the holder never said it held the directory")
	}

	s, err := pebble.Open(t.Context(), pebble.Config{Dir: dir})
	if err == nil {
		_ = s.Close()
		t.Fatal("a second process opened a directory another process holds")
	}
	if !errors.Is(err, iqkvs.ErrConflict) {
		t.Fatalf("a second process's Open returned %v, want ErrConflict", err)
	}
	var op *iqkvs.OpError
	if !errors.As(err, &op) || op.Kind != iqkvs.KindConflict || op.Retry != iqkvs.RetryNever {
		t.Errorf("a second process's Open is %#v, want a conflict never to be retried", op)
	}
}
