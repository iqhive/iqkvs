package consul_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
)

// sockets numbers the abstract sockets unixAgent makes, so that two tests in
// one process never name the same one.
var sockets atomic.Int64

// unixAgent is a fake agent listening on a unix socket, and the address a
// configuration names it by.
//
// The socket is a file in the test's own directory when its path fits the
// kernel's limit on a socket's name, and otherwise, on Linux, a socket in the
// abstract namespace, which is named with a leading @ and has no file.
func unixAgent(t *testing.T) (*fakeAgent, string) {
	t.Helper()
	name := filepath.Join(t.TempDir(), "agent.sock")
	if len(name) > 100 {
		if runtime.GOOS != "linux" {
			t.Skipf("the test directory's path is too long for a unix socket's name on %s", runtime.GOOS)
		}
		name = fmt.Sprintf("@iqkvs-consul-%d-%d", os.Getpid(), sockets.Add(1))
	}
	l, err := net.Listen("unix", name)
	if err != nil {
		t.Skipf("this platform cannot listen on a unix socket: %v", err)
	}
	return newFakeAgentOn(t, l), "unix://" + name
}

// TestAUnixSocketIsThisMachine decides how the plain-HTTP rule reads an agent
// on a unix socket: as one on this machine, which a socket is, so it is reached
// over plain HTTP without InsecurePlaintext and the startup record says so.
func TestAUnixSocketIsThisMachine(t *testing.T) {
	clearConsulEnvironment(t)
	agent, address := unixAgent(t)

	var logged bytes.Buffer
	store, err := consul.Open(t.Context(), consul.Config{
		Address: address, Prefix: "app", Logger: slog.New(slog.NewTextHandler(&logged, nil)),
	})
	if err != nil {
		t.Fatalf("an agent on a unix socket was refused: %v", err)
	}
	_ = store.Close()
	if len(agent.seen()) == 0 {
		t.Error("the agent on the socket saw no request")
	}
	for _, want := range []string{"https=false", "insecure_plaintext=false"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("the startup record does not say %s", want)
		}
	}
}

// TestAUnixAddressNamesASocket holds Validate to refusing a unix:// address
// that names no socket.
func TestAUnixAddressNamesASocket(t *testing.T) {
	for _, address := range []string{"unix://", "unix://http://agent:8500"} {
		if err := (consul.Config{Address: address, InsecurePlaintext: true}).Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v", address, err)
		}
	}
}
