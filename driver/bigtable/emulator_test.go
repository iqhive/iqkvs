package bigtable_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"

	bt "cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/bttest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bigtable"
	"github.com/iqhive/iqkvs/dsn"
)

// emulatorEnv is the variable the client library reads, with the effect
// Config.Emulator has. These tests clear it, so that one set in a developer's
// shell cannot change what they decide.
const emulatorEnv = "BIGTABLE_EMULATOR_HOST"

// TestAnEmulatorIsLocalOrAskedFor holds the emulator to one rule: it is on
// this machine, or the configuration says in a field named for what it costs
// that it may be on another.
//
// An emulator connection has no transport security and no authentication, and
// Emulator accepted any address, so a configuration naming a host elsewhere
// sent every key and value across the network in cleartext to whatever
// answered there. An emulator started beside the tests is on the loopback
// interface, so that stays accepted with nothing said.
func TestAnEmulatorIsLocalOrAskedFor(t *testing.T) {
	t.Setenv(emulatorEnv, "")
	base := bigtable.Config{Project: "p", Instance: "i", Table: "t"}

	for _, emulator := range []string{"localhost:8086", "127.0.0.1:8086", "[::1]:8086", "localhost"} {
		cfg := base
		cfg.Emulator = emulator
		if err := cfg.Validate(); err != nil {
			t.Errorf("an emulator at %s was refused: %v", emulator, err)
		}
	}
	for _, emulator := range []string{"bigtable-emulator:8086", "10.0.0.7:8086", "emulator.internal"} {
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

	// A connection string cannot say InsecurePlaintext, for the reason no
	// connection string can turn verification off.
	u, err := dsn.Parse("bigtable://p/i/t?emulator=bigtable-emulator%3A8086")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := bigtable.ConfigFromDSN(u)
	if err == nil {
		err = cfg.Validate()
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a connection string naming an emulator on another machine returned %v", err)
	}
}

// TestTheStartupRecordSaysItIsAnEmulator decides that a store connected to an
// emulator says so where an operator reads, and says so conspicuously when the
// emulator is on another machine by permission.
func TestTheStartupRecordSaysItIsAnEmulator(t *testing.T) {
	e := server(t)

	opened := func(t *testing.T, cfg bigtable.Config) (record, rendered string) {
		t.Helper()
		var logged bytes.Buffer
		cfg.Logger = slog.New(slog.NewTextHandler(&logged, nil))
		store, err := bigtable.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		rendered = store.String()
		_ = store.Close()
		return logged.String(), rendered
	}

	t.Run("NamedInTheConfiguration", func(t *testing.T) {
		t.Setenv(emulatorEnv, "")
		record, _ := opened(t, e.config(e.newTable(t)))
		for _, want := range []string{"emulator=true", "insecure_plaintext=false"} {
			if !strings.Contains(record, want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
	})

	t.Run("OnAnotherMachineByPermission", func(t *testing.T) {
		t.Setenv(emulatorEnv, "")
		addr := remoteEmulator(t)
		cfg := bigtable.Config{Project: project, Instance: instance, Table: "remote", Emulator: addr}
		if _, err := bigtable.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("an emulator at %s, which is not a loopback address, returned %v", addr, err)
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

// remoteEmulator starts an emulator on this machine's own non-loopback
// address, with a table named remote on it, or skips when the machine has no
// such address, which a sandbox may not.
func remoteEmulator(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Skipf("listing this machine's addresses: %v", err)
	}
	var ip net.IP
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() && ipnet.IP.To4() != nil {
			ip = ipnet.IP
			break
		}
	}
	if ip == nil {
		t.Skip("this machine has no non-loopback IPv4 address to listen on")
	}
	srv, err := bttest.NewServer(net.JoinHostPort(ip.String(), "0"))
	if err != nil {
		t.Skipf("this machine will not listen on its own non-loopback address: %v", err)
	}
	t.Cleanup(srv.Close)

	conn, err := grpc.NewClient("passthrough:///"+srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	admin, err := bt.NewAdminClient(context.Background(), project, instance, option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	if err := admin.CreateTable(t.Context(), "remote"); err != nil {
		t.Fatalf("creating table: %v", err)
	}
	if err := admin.CreateColumnFamily(t.Context(), "remote", bigtable.DefaultFamily); err != nil {
		t.Fatalf("creating family: %v", err)
	}
	return srv.Addr
}
