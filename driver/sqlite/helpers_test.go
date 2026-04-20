package sqlite_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/driver/sqlite"
)

// open opens a store over a new file in a temporary directory, created, at
// the default configuration but for what mod changes.
func open(tb testing.TB, mod func(*sqlite.Config)) *sqlite.Store {
	tb.Helper()
	cfg := sqlite.Config{Path: filepath.Join(tb.TempDir(), "kv.db"), Create: true}
	if mod != nil {
		mod(&cfg)
	}
	s, err := sqlite.Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("opening a store: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

// dsnPath writes a path as the path of a connection string, with forward
// slashes and after the slash that ends the authority, for the reason
// driver/bbolt's helper gives.
func dsnPath(path string) string {
	p := filepath.ToSlash(path)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}
