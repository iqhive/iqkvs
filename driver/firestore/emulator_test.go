package firestore_test

import (
	"bytes"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/dsn"
)

// emulatorEnv is the variable the library's high-level client reads. This
// driver never connects to the address it holds and reads it only in Open, to
// refuse when it is set and Emulator is empty; these tests set it, so that one
// set in a developer's shell is seen to change nothing Validate decides, and
// nothing a store opened with Emulator set reaches.
const emulatorEnv = "FIRESTORE_EMULATOR_HOST"

// TestAnEmulatorIsLocalOrAskedFor holds the emulator to one rule: it is on
// this machine, or the configuration says in a field named for what it costs
// that it may be on another. It needs no backend: the rule is Validate's.
func TestAnEmulatorIsLocalOrAskedFor(t *testing.T) {
	t.Setenv(emulatorEnv, "10.0.0.9:8080")
	base := firestore.Config{ProjectID: "p", Collection: "c"}

	for _, emulator := range []string{"localhost:8080", "127.0.0.1:8080", "[::1]:8080", "localhost"} {
		cfg := base
		cfg.Emulator = emulator
		if err := cfg.Validate(); err != nil {
			t.Errorf("an emulator at %s was refused: %v", emulator, err)
		}
	}
	for _, emulator := range []string{"firestore-emulator:8080", "10.0.0.7:8080", "emulator.internal"} {
		cfg := base
		cfg.Emulator = emulator
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("an emulator at %s, on another machine, returned %v", emulator, err)
		}
		cfg.InsecurePlaintext = true
		if err := cfg.Validate(); err != nil {
			t.Errorf("an emulator at %s with InsecurePlaintext was refused: %v", emulator, err)
		}
	}

	// A connection string can select plaintext to an emulator on the
	// loopback interface, as emulator=, and that is all it can turn off: it
	// cannot say InsecurePlaintext, so an emulator anywhere else is refused.
	local, err := dsn.Parse("firestore://p/(default)/c?emulator=127.0.0.1%3A8080")
	if err != nil {
		t.Fatal(err)
	}
	if cfg, err := firestore.ConfigFromDSN(local); err != nil || cfg.Validate() != nil || cfg.Emulator != "127.0.0.1:8080" {
		t.Errorf("a connection string naming an emulator on loopback gave %+v, %v", cfg, err)
	}
	u, err := dsn.Parse("firestore://p/(default)/c?emulator=firestore-emulator%3A8080")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := firestore.ConfigFromDSN(u)
	if err == nil {
		err = cfg.Validate()
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a connection string naming an emulator on another machine returned %v", err)
	}
}

// TestTheStartupRecordSaysItIsAnEmulator decides that a store connected to an
// emulator says so where an operator reads, and says so conspicuously when the
// emulator is on another machine by permission; and that the environment
// variable the library's other client reads reaches nothing here.
func TestTheStartupRecordSaysItIsAnEmulator(t *testing.T) {
	addr := emulator(t)
	opened := func(t *testing.T, cfg firestore.Config) (record, rendered string) {
		t.Helper()
		var logged bytes.Buffer
		cfg.Logger = slog.New(slog.NewTextHandler(&logged, nil))
		store, err := firestore.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		rendered = store.String()
		_ = store.Close()
		return logged.String(), rendered
	}

	t.Run("NamedInTheConfiguration", func(t *testing.T) {
		// A variable naming nothing reachable changes nothing: the store
		// reaches the emulator its configuration names.
		t.Setenv(emulatorEnv, "127.0.0.1:1")
		record, _ := opened(t, config(t))
		for _, want := range []string{"emulator=true", "insecure_plaintext=false"} {
			if !strings.Contains(record, want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
	})

	t.Run("OnAnotherMachineByPermission", func(t *testing.T) {
		remote := nonLoopbackAddress(t, addr)
		cfg := firestore.Config{ProjectID: project, Collection: newCollection(), Emulator: remote}
		if _, err := firestore.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("an emulator at a non-loopback address returned %v", err)
		}
		cfg.InsecurePlaintext = true
		record, rendered := opened(t, cfg)
		for _, want := range []string{"emulator=true", "insecure_plaintext=true"} {
			if !strings.Contains(record, want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
		if !strings.Contains(rendered, "InsecurePlaintext: true") {
			t.Error("the store's rendering does not say an emulator on another machine was permitted")
		}
	})
}

// nonLoopbackAddress forwards a port on this machine's own non-loopback
// address to the emulator, or skips when the machine has no such address.
func nonLoopbackAddress(t *testing.T, target string) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Skipf("listing this machine's addresses: %v", err)
	}
	var ip net.IP
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && !n.IP.IsLoopback() && n.IP.To4() != nil {
			ip = n.IP
			break
		}
	}
	if ip == nil {
		t.Skip("this machine has no non-loopback IPv4 address to listen on")
	}
	l, err := net.Listen("tcp", net.JoinHostPort(ip.String(), "0"))
	if err != nil {
		t.Skipf("this machine will not listen on its own non-loopback address: %v", err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		close(done)
		_ = l.Close()
	})
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go relay(c, target, done)
		}
	}()
	return l.Addr().String()
}

// relay copies a connection to the target and back until either side closes
// or the test ends.
func relay(c net.Conn, target string, done <-chan struct{}) {
	defer c.Close()
	up, err := net.Dial("tcp", target)
	if err != nil {
		return
	}
	defer up.Close()
	// Either direction ending ends the pair; the second to end finds the
	// signal already given and does not wait to give it again.
	finished := make(chan struct{}, 1)
	signal := func() {
		select {
		case finished <- struct{}{}:
		default:
		}
	}
	go func() { _, _ = copyConn(up, c); signal() }()
	go func() { _, _ = copyConn(c, up); signal() }()
	select {
	case <-finished:
	case <-done:
	}
}

func copyConn(dst, src net.Conn) (int64, error) {
	buf := make([]byte, 32<<10)
	var n int64
	for {
		r, err := src.Read(buf)
		if r > 0 {
			w, werr := dst.Write(buf[:r])
			n += int64(w)
			if werr != nil {
				return n, werr
			}
		}
		if err != nil {
			return n, err
		}
	}
}
