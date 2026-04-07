package pebble_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	pdb "github.com/cockroachdb/pebble/v2"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// open returns a store over a fresh directory, closed when the test ends.
func open(t testing.TB, adjust ...func(*pebble.Config)) *pebble.Store {
	t.Helper()
	cfg := pebble.Config{Dir: filepath.Join(t.TempDir(), "db"), NoSync: true}
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := pebble.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *pebble.Config) { c.Clock = clock })
	}, kvtest.WithClock(clock))
}

func TestConformanceSyncing(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *pebble.Config) { c.Clock = clock; c.NoSync = false })
	}, kvtest.WithClock(clock))
}

func TestConformanceNested(t *testing.T) {
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Prefix":            func(s iqkvs.Store) iqkvs.Store { return namespace.Prefix(s, "app") },
		"Emulate":           func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixOverEmulate": func(s iqkvs.Store) iqkvs.Store { return namespace.Prefix(emulate.Wrap(s), "ns") },
		"Timeout":           func(s iqkvs.Store) iqkvs.Store { return iqkvs.WithTimeout(s, time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			clock := kvtest.NewClock()
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
				return wrap(open(t, func(c *pebble.Config) { c.Clock = clock }))
			}, kvtest.WithClock(clock))
		})
	}
}

// Two stores on one directory would each believe they were the only writer,
// and the locks this driver's compare-and-swap relies on would be two sets.
func TestSecondOpenIsRefused(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	first, err := pebble.Open(t.Context(), pebble.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := pebble.Open(t.Context(), pebble.Config{Dir: dir}); !errors.Is(err, iqkvs.ErrConflict) {
		t.Fatalf("a second open returned %v, want ErrConflict", err)
	}
}

func TestDataSurvivesReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, err := pebble.Open(t.Context(), pebble.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment(t.Context(), "n", 41, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = pebble.Open(t.Context(), pebble.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v, found, err := s.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("after reopening: %q %v %v", v, found, err)
	}
	if n, err := s.Increment(t.Context(), "n", 1, 0); err != nil || n != 42 {
		t.Errorf("the counter after reopening is %d, %v", n, err)
	}
}

// A token from a key's first life must not match its second, across a reopen:
// the births are reserved in blocks that are written before any of them is
// handed out, so a restart never reissues one.
func TestVersionsDoNotRepeatAfterDeletionOrReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, err := pebble.Open(t.Context(), pebble.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "k", []byte("first")); err != nil {
		t.Fatal(err)
	}
	first, _, err := s.GetVersioned(t.Context(), "k")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(t.Context(), "k"); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s, err = pebble.Open(t.Context(), pebble.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Set(t.Context(), "k", []byte("second")); err != nil {
		t.Fatal(err)
	}
	swapped, _, err := s.CompareAndSwap(t.Context(), "k", first.Version, []byte("third"), iqkvs.WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if swapped {
		t.Error("a token from the key's first life swapped its second")
	}
}

// The caller's keyspace is any bytes, including the empty key and bytes that
// look like the driver's own record, and Clear removes all of it and nothing of
// the driver's.
func TestTheCallersKeyspaceIsItsOwn(t *testing.T) {
	s := open(t)
	for _, k := range []string{"", "m", "mbirth", "\xff\xff", "d"} {
		if err := s.Set(t.Context(), k, []byte("v")); err != nil {
			t.Fatalf("setting %q: %v", k, err)
		}
	}
	if n, err := s.Len(t.Context()); err != nil || n != 5 {
		t.Errorf("Len is %d, %v; want the five keys written", n, err)
	}
	if err := s.Clear(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Len(t.Context()); err != nil || n != 0 {
		t.Errorf("after Clear, Len is %d, %v", n, err)
	}
	// The driver's own record survived, so a key created now gets a birth
	// from the reserved block rather than from a restarted count.
	if err := s.Set(t.Context(), "after", []byte("v")); err != nil {
		t.Errorf("writing after Clear: %v", err)
	}
}

func TestSweepRemovesOnlyExpiredRecords(t *testing.T) {
	clock := kvtest.NewClock()
	s := open(t, func(c *pebble.Config) { c.Clock = clock })
	if err := s.SetTTL(t.Context(), "short", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "long", []byte("v")); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	n, err := s.Sweep(t.Context())
	if err != nil || n != 1 {
		t.Fatalf("Sweep removed %d, %v; want 1", n, err)
	}
	if _, found, _ := s.Get(t.Context(), "long"); !found {
		t.Error("Sweep removed a live key")
	}
}

func TestOrderedScanWithBoundsAndReverse(t *testing.T) {
	s := open(t)
	for _, k := range []string{"a", "b1", "b2", "b3", "c"} {
		if err := s.Set(t.Context(), k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	collect := func(o iqkvs.ScanOptions) string {
		var got []string
		for k, err := range s.Keys(t.Context(), o) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, k)
		}
		return strings.Join(got, ",")
	}
	for name, tc := range map[string]struct {
		o    iqkvs.ScanOptions
		want string
	}{
		"prefix":         {iqkvs.ScanOptions{Prefix: "b", Unbounded: true}, "b1,b2,b3"},
		"prefix reverse": {iqkvs.ScanOptions{Prefix: "b", Unbounded: true, Direction: iqkvs.Reverse}, "b3,b2,b1"},
		"range":          {iqkvs.ScanOptions{Start: "b2", End: "c", Unbounded: true}, "b2,b3"},
		"range reverse":  {iqkvs.ScanOptions{Start: "b2", End: "c", Unbounded: true, Direction: iqkvs.Reverse}, "b3,b2"},
		"limit":          {iqkvs.ScanOptions{Limit: 2}, "a,b1"},
		"all reverse":    {iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}, "c,b3,b2,b1,a"},
	} {
		if got := collect(tc.o); got != tc.want {
			t.Errorf("%s: got %s, want %s", name, got, tc.want)
		}
	}
}

// A scan is a snapshot: a write made from inside the loop neither blocks it nor
// appears in it.
func TestAScanIsASnapshot(t *testing.T) {
	s := open(t)
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(t.Context(), k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	var seen []string
	for k, err := range s.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true, Consistent: true}) {
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, k)
		if err := s.Set(t.Context(), "z"+k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if strings.Join(seen, ",") != "a,b,c" {
		t.Errorf("the scan saw %v, which includes a write made after it began", seen)
	}
}

func TestReadOnlyRefusesWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, err := pebble.Open(t.Context(), pebble.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	ro, err := pebble.Open(t.Context(), pebble.Config{Dir: dir, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if v, found, err := ro.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a read-only store read %q %v %v", v, found, err)
	}
	if err := ro.Set(t.Context(), "k", []byte("w")); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a write to a read-only store returned %v, want ErrUnsupported", err)
	}
}

func TestDescriptorFollowsConfiguration(t *testing.T) {
	if d := open(t, func(c *pebble.Config) { c.NoSync = false }).Descriptor(); d.Durability != iqkvs.Fsynced {
		t.Errorf("the default durability is %v", d.Durability)
	}
	if d := open(t).Descriptor(); d.Durability != iqkvs.OSBuffered {
		t.Errorf("with NoSync the durability is %v", d.Durability)
	}
}

func TestConnectionStrings(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	r := dsn.NewRegistry()
	if err := pebble.Register(r); err != nil {
		t.Fatal(err)
	}
	s, err := r.Open(t.Context(), "pebble://"+dsnPath(dir)+"?nosync=true")
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(s)
	if d := iqkvs.Inspect(s); d.Durability != iqkvs.OSBuffered {
		t.Errorf("nosync=true in the string gave %v", d.Durability)
	}
	if _, err := r.Open(t.Context(), "pebble://somehost/db"); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a host in the string returned %v", err)
	}
}

// A drive is written after the slash that ends the authority, and the slash is
// dropped only where a drive is a thing a path can have. Anywhere else "C:" is
// an ordinary directory name and the path is kept as written.
func TestADriveFollowsTheAuthority(t *testing.T) {
	driveDir := "/C:/data"
	if runtime.GOOS == "windows" {
		driveDir = "C:/data"
	}
	for _, c := range []struct{ raw, dir string }{
		{"pebble:///C:/data", driveDir},
		{"pebble:///var/lib/app/db", "/var/lib/app/db"},
		{"pebble://./db", "./db"},
	} {
		u, err := dsn.Parse(c.raw)
		if err != nil {
			t.Fatalf("Parse(%q): %v", c.raw, err)
		}
		cfg, err := pebble.ConfigFromDSN(u)
		if err != nil {
			t.Errorf("%q: %v", c.raw, err)
			continue
		}
		if cfg.Dir != c.dir {
			t.Errorf("%q: Dir = %q, want %q", c.raw, cfg.Dir, c.dir)
		}
	}
}

// dsnPath writes a directory as the path of a pebble connection string: with
// forward slashes, and after the slash that ends the authority. On Windows a
// temporary directory begins with its drive, and appended to "pebble://" as it
// stands the drive became the authority and the backslashes made the string
// something no URL parser accepts.
func dsnPath(dir string) string {
	p := filepath.ToSlash(dir)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

func TestClosedStoreRefusesEverything(t *testing.T) {
	s := open(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("a second Close returned %v", err)
	}
	if _, _, err := s.Get(context.Background(), "k"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Get after Close returned %v", err)
	}
}

// TestMappingDocumentMatchesTheStore holds MAPPING.md to a running store.
func TestMappingDocumentMatchesTheStore(t *testing.T) {
	m := kvtest.CheckMapping(t, open(t), "MAPPING.md")
	if m.Tier != kvtest.Tier2 {
		t.Errorf("the document claims %v and this driver is Tier 2", m.Tier)
	}
}

// Every byte the store hands out is the caller's: nothing returned is a slice
// of Pebble's, which would be freed or reused once its closer ran. Closing the
// store releases all of Pebble's memory, so a value that survives it intact
// was copied.
func TestReturnedBytesOutliveTheStore(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, err := pebble.Open(t.Context(), pebble.Config{Dir: dir, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Repeat("v", 4096)
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(t.Context(), k, []byte(want)); err != nil {
			t.Fatal(err)
		}
	}
	got, _, err := s.Get(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	many, err := s.GetMany(t.Context(), []string{"b", "c"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var scanned [][]byte
	for e, err := range s.Scan(t.Context(), iqkvs.ScanOptions{Unbounded: true, Values: true}) {
		if err != nil {
			t.Fatal(err)
		}
		scanned = append(scanned, e.Value)
	}
	versioned, _, err := s.GetVersioned(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Churn the heap, so memory Pebble released is likely to be reused.
	for range 64 {
		_ = make([]byte, 64<<10)
	}
	check := func(what string, b []byte) {
		if string(b) != want {
			t.Errorf("%s changed after the store closed", what)
		}
	}
	check("Get", got)
	check("GetVersioned", versioned.Value)
	for i, r := range many {
		check(fmt.Sprintf("GetMany[%d]", i), r.Value)
	}
	for i, b := range scanned {
		check(fmt.Sprintf("Scan[%d]", i), b)
	}
}

// A loop body may close the store. The scan it is in must neither hold the
// close up nor touch Pebble after it, and says so with ErrClosed at the next
// page rather than ending as though the keys had run out.
func TestClosingFromInsideAScan(t *testing.T) {
	for _, consistent := range []bool{false, true} {
		t.Run(fmt.Sprintf("Consistent=%v", consistent), func(t *testing.T) {
			s, err := pebble.Open(t.Context(), pebble.Config{Dir: filepath.Join(t.TempDir(), "db"), NoSync: true})
			if err != nil {
				t.Fatal(err)
			}
			// More than a page, so the scan has to come back for another.
			items := make([]iqkvs.SetItem, 600)
			for i := range items {
				items[i] = iqkvs.SetItem{Key: fmt.Sprintf("k%04d", i), Value: []byte("v")}
			}
			if err := s.AtomicSetMany(t.Context(), items); err != nil {
				t.Fatal(err)
			}
			seen, closedErr := 0, error(nil)
			for _, err := range s.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true, Consistent: consistent}) {
				if err != nil {
					closedErr = err
					break
				}
				seen++
				if seen == 10 {
					if err := s.Close(); err != nil {
						t.Fatalf("closing from inside the loop: %v", err)
					}
				}
			}
			if !errors.Is(closedErr, iqkvs.ErrClosed) {
				t.Errorf("after %d keys the scan ended with %v, want ErrClosed", seen, closedErr)
			}
		})
	}
}

// Close waits for operations in flight and refuses those after it, and neither
// side panics, which is what Pebble does when it is used after closing.
func TestCloseRacesOperations(t *testing.T) {
	s, err := pebble.Open(t.Context(), pebble.Config{Dir: filepath.Join(t.TempDir(), "db"), NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := 0; ; i++ {
				key := fmt.Sprintf("g%d/%d", g, i%32)
				var err error
				switch i % 4 {
				case 0:
					err = s.Set(ctx, key, []byte("v"))
				case 1:
					_, _, err = s.Get(ctx, key)
				case 2:
					_, err = s.Increment(ctx, key+"n", 1, 0)
				case 3:
					for _, e := range s.Keys(ctx, iqkvs.ScanOptions{Prefix: fmt.Sprintf("g%d/", g), Unbounded: true}) {
						if e != nil {
							err = e
							break
						}
					}
				}
				if errors.Is(err, iqkvs.ErrClosed) {
					return
				}
				if err != nil {
					t.Errorf("before the store closed: %v", err)
					return
				}
			}
		})
	}
	time.Sleep(50 * time.Millisecond)
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	wg.Wait()
}

func TestSnapshotIsAPointInTime(t *testing.T) {
	clock := kvtest.NewClock()
	s := open(t, func(c *pebble.Config) { c.Clock = clock })
	ctx := t.Context()
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetTTL(ctx, "short", []byte("x"), time.Second); err != nil {
		t.Fatal(err)
	}
	view, err := s.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()

	if err := s.Set(ctx, "a", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "b", []byte("new")); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)

	if v, found, err := view.Get(ctx, "a"); err != nil || !found || string(v) != "1" {
		t.Errorf("the view read a as %q %v %v, want the value before the write", v, found, err)
	}
	if _, found, _ := view.Get(ctx, "b"); found {
		t.Error("the view saw a key written after it was taken")
	}
	if _, found, _ := view.Get(ctx, "short"); !found {
		t.Error("a key live when the view was taken expired inside it")
	}
	if _, found, _ := s.Get(ctx, "short"); found {
		t.Error("the store did not expire the key the view kept")
	}
	var keys []string
	for e, err := range view.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, e.Key)
	}
	if strings.Join(keys, ",") != "a,short" {
		t.Errorf("the view scanned %v", keys)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := view.Get(ctx, "a"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a closed view read with %v", err)
	}
	if err := view.Close(); err != nil {
		t.Errorf("a second Close: %v", err)
	}
}

// A view left open is released by the store's Close, and says ErrClosed after.
func TestStoreCloseReleasesOpenSnapshots(t *testing.T) {
	s, err := pebble.Open(t.Context(), pebble.Config{Dir: filepath.Join(t.TempDir(), "db"), NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	view, err := s.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("closing with a view open: %v", err)
	}
	if _, _, err := view.Get(t.Context(), "a"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a view of a closed store read with %v", err)
	}
	if err := view.Close(); err != nil {
		t.Errorf("closing a view of a closed store: %v", err)
	}
}

// valueDiff describes a value read back against the one expected by their
// lengths and whether they are equal, so that a failure message carries no
// value.
func valueDiff(got, want []byte) string {
	return fmt.Sprintf("%d bytes (want %d, equal %v)", len(got), len(want), bytes.Equal(got, want))
}

// listDiff describes a list of keys, or of entries, against the one expected
// by their lengths and the first position at which they differ, so that a
// failure message carries no key and no value.
func listDiff(got, want []string) string {
	i := 0
	for i < len(got) && i < len(want) && got[i] == want[i] {
		i++
	}
	if i == len(got) && i == len(want) {
		return fmt.Sprintf("the %d entries wanted", i)
	}
	return fmt.Sprintf("%d entries (want %d, the first difference at position %d)", len(got), len(want), i)
}

// keyed is an operation of the store on one key, which reports the error it
// returned.
type keyed struct {
	name string
	run  func(ctx context.Context, s *pebble.Store, key string) error
}

// keyedOperations is every operation of the store on one key that refuses a
// value it cannot decode, each as it would be called on a key holding a value.
// Set, SetString and SetTTL read the previous record only to carry its birth
// and version forward, and overwrite one they cannot decode, as SetMany and
// AtomicSetMany do; Delete removes the key without reading it. They are left
// out.
func keyedOperations() []keyed {
	v := []byte("v")
	version := iqkvs.Version{Driver: "pebble", Token: make([]byte, 16)}
	return []keyed{
		{"Get", func(ctx context.Context, s *pebble.Store, k string) error { _, _, err := s.Get(ctx, k); return err }},
		{"GetString", func(ctx context.Context, s *pebble.Store, k string) error {
			_, _, err := s.GetString(ctx, k)
			return err
		}},
		{"Append", func(ctx context.Context, s *pebble.Store, k string) error {
			_, _, err := s.Append(ctx, k, nil)
			return err
		}},
		{"View", func(ctx context.Context, s *pebble.Store, k string) error {
			_, err := s.View(ctx, k, func([]byte) error { return nil })
			return err
		}},
		{"Exists", func(ctx context.Context, s *pebble.Store, k string) error { _, err := s.Exists(ctx, k); return err }},
		{"Touch", func(ctx context.Context, s *pebble.Store, k string) error {
			_, err := s.Touch(ctx, k, time.Hour)
			return err
		}},
		{"Persist", func(ctx context.Context, s *pebble.Store, k string) error { _, err := s.Persist(ctx, k); return err }},
		{"GetAndTouch", func(ctx context.Context, s *pebble.Store, k string) error {
			_, _, err := s.GetAndTouch(ctx, k, time.Hour)
			return err
		}},
		{"Expiration", func(ctx context.Context, s *pebble.Store, k string) error { _, err := s.Expiration(ctx, k); return err }},
		{"Create", func(ctx context.Context, s *pebble.Store, k string) error {
			_, err := s.Create(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Replace", func(ctx context.Context, s *pebble.Store, k string) error {
			_, err := s.Replace(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"GetVersioned", func(ctx context.Context, s *pebble.Store, k string) error {
			_, _, err := s.GetVersioned(ctx, k)
			return err
		}},
		{"Revision", func(ctx context.Context, s *pebble.Store, k string) error {
			_, _, err := s.Revision(ctx, k)
			return err
		}},
		{"CompareAndSwap", func(ctx context.Context, s *pebble.Store, k string) error {
			_, _, err := s.CompareAndSwap(ctx, k, version, v, iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndDelete", func(ctx context.Context, s *pebble.Store, k string) error {
			_, err := s.CompareAndDelete(ctx, k, version)
			return err
		}},
		{"CompareAndSwapValue", func(ctx context.Context, s *pebble.Store, k string) error {
			_, err := s.CompareAndSwapValue(ctx, k, v, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", func(ctx context.Context, s *pebble.Store, k string) error {
			_, _, err := s.Swap(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Increment", func(ctx context.Context, s *pebble.Store, k string) error {
			_, err := s.Increment(ctx, k, 1, 0)
			return err
		}},
		{"GetMany", func(ctx context.Context, s *pebble.Store, k string) error {
			res, err := s.GetMany(ctx, []string{k}, nil)
			if err == nil && len(res) == 1 {
				err = res[0].Err
			}
			return err
		}},
	}
}

// writeForeign stores bytes this driver did not write under key, through the
// escape hatch, in the caller's keyspace, and returns them.
func writeForeign(t *testing.T, s *pebble.Store, key string) []byte {
	t.Helper()
	raw := []byte("not an envelope")
	if err := s.DB().Set(append([]byte{'d'}, key...), raw, pdb.Sync); err != nil {
		t.Fatal(err)
	}
	return raw
}

func rawValue(t *testing.T, s *pebble.Store, key string) []byte {
	t.Helper()
	v, closer, err := s.DB().Get(append([]byte{'d'}, key...))
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	return bytes.Clone(v)
}

// A value this driver did not write is corruption to every operation that
// needs what it holds, and none of them changes it: such an operation refuses
// rather than guessing what the value held.
func TestAForeignValueIsCorruptToEveryReader(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	raw := writeForeign(t, s, "k")
	for _, op := range keyedOperations() {
		t.Run(op.name, func(t *testing.T) {
			err := op.run(ctx, s, "k")
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("%s of a foreign value returned %v, want ErrCorrupt", op.name, err)
			}
			var oe *iqkvs.OpError
			if !errors.As(err, &oe) || oe.Kind != iqkvs.KindCorrupt || oe.Retry != iqkvs.RetryNever {
				t.Errorf("%s of a foreign value is not classified as corrupt: %v", op.name, err)
			}
			if got := rawValue(t, s, "k"); !bytes.Equal(got, raw) {
				t.Errorf("%s changed the foreign value", op.name)
			}
		})
	}

	// The enumerations, the counts and a snapshot read the value, and refuse
	// too.
	for name, run := range map[string]func() error{
		"Scan": func() error {
			for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		},
		"Keys": func() error {
			for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		},
		"Len":   func() error { _, err := s.Len(ctx); return err },
		"Bytes": func() error { _, err := s.Bytes(ctx); return err },
		"Snapshot": func() error {
			snap, err := s.Snapshot(ctx)
			if err != nil {
				return err
			}
			defer snap.Close()
			_, _, err = snap.Get(ctx, "k")
			return err
		},
	} {
		if err := run(); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s over a foreign value returned %v, want ErrCorrupt", name, err)
		}
	}

	// A sweep removes only what it can read as expired, and leaves the
	// foreign value; a batch write replaces it, as Set does.
	if n, err := s.Sweep(ctx); err != nil || n != 0 {
		t.Errorf("Sweep returned %d, %v", n, err)
	}
	if got := rawValue(t, s, "k"); !bytes.Equal(got, raw) {
		t.Error("Sweep removed a value it could not read")
	}
	if err := s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("mine")}}); err != nil {
		t.Fatal(err)
	}
	if v, _, err := s.Get(ctx, "k"); err != nil || string(v) != "mine" {
		t.Errorf("after a batch write over a foreign value, Get returned %s, %v", valueDiff(v, []byte("mine")), err)
	}
}

// A key longer than the configured limit is refused by every operation that
// names a key, batches and a snapshot's Get included, before anything is
// written. The empty key is a key here, so length is the refusal every
// operation shares.
func TestALongKeyIsRefusedByEveryOperation(t *testing.T) {
	s := open(t, func(c *pebble.Config) { c.MaxKeyBytes = 8 })
	ctx := t.Context()
	ops := append(keyedOperations(),
		keyed{"Set", func(ctx context.Context, s *pebble.Store, k string) error { return s.Set(ctx, k, []byte("v")) }},
		keyed{"SetString", func(ctx context.Context, s *pebble.Store, k string) error { return s.SetString(ctx, k, "v") }},
		keyed{"SetTTL", func(ctx context.Context, s *pebble.Store, k string) error {
			return s.SetTTL(ctx, k, []byte("v"), time.Hour)
		}},
		keyed{"Delete", func(ctx context.Context, s *pebble.Store, k string) error { return s.Delete(ctx, k) }},
		keyed{"SetMany", func(ctx context.Context, s *pebble.Store, k string) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("v")}})
		}},
		keyed{"DeleteMany", func(ctx context.Context, s *pebble.Store, k string) error { return s.DeleteMany(ctx, []string{k}) }},
		keyed{"AtomicSetMany", func(ctx context.Context, s *pebble.Store, k string) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "fine", Value: []byte("v")}, {Key: k, Value: []byte("v")}})
		}},
		keyed{"AtomicDeleteMany", func(ctx context.Context, s *pebble.Store, k string) error {
			return s.AtomicDeleteMany(ctx, []string{"fine", k})
		}},
		keyed{"SnapshotGet", func(ctx context.Context, s *pebble.Store, k string) error {
			snap, err := s.Snapshot(ctx)
			if err != nil {
				return err
			}
			defer snap.Close()
			_, _, err = snap.Get(ctx, k)
			return err
		}},
	)
	for _, op := range ops {
		if err := op.run(ctx, s, "nine-byte"); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
			t.Errorf("%s of a nine-byte key returned %v, want ErrKeyTooLarge", op.name, err)
		}
	}
	if n, err := s.Len(ctx); err != nil || n != 0 {
		t.Errorf("the refused operations left %d keys, %v", n, err)
	}
}

// A birth record that is not eight bytes is corruption, found at Open, and
// the store does not open over it.
func TestACorruptBirthRecordFailsOpen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, err := pebble.Open(t.Context(), pebble.Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DB().Set([]byte("mbirth"), []byte{1, 2, 3}, pdb.Sync); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = pebble.Open(t.Context(), pebble.Config{Dir: dir})
	var oe *iqkvs.OpError
	if !errors.Is(err, iqkvs.ErrCorrupt) || !errors.As(err, &oe) || oe.Operation != iqkvs.OpOpen || oe.Kind != iqkvs.KindCorrupt {
		t.Errorf("Open over a corrupt birth record returned %v", err)
	}
}

// Births are reserved a block at a time, and a store that uses up its block
// reserves the next before it hands out another, so the high-water mark on
// disk is always ahead of every birth issued and no birth is issued twice.
func TestBirthsAreReservedAheadOfUse(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	items := make([]iqkvs.SetItem, 1100)
	for i := range items {
		items[i] = iqkvs.SetItem{Key: "k" + strings.Repeat("0", 4-len(itoa(i))) + itoa(i), Value: []byte("v")}
	}
	if err := s.SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	v, closer, err := s.DB().Get([]byte("mbirth"))
	if err != nil {
		t.Fatal(err)
	}
	mark := binary.BigEndian.Uint64(v)
	_ = closer.Close()
	if mark != 1+2*1024 {
		t.Errorf("after 1100 births the reserved mark is %d, want two blocks of 1024 past the first birth", mark)
	}

	// A version token starts with the item's birth.
	seen := make(map[uint64]bool, len(items))
	for _, it := range items {
		vv, found, err := s.GetVersioned(ctx, it.Key)
		if err != nil || !found {
			t.Fatalf("reading an item back returned found %v, %v", found, err)
		}
		birth := binary.BigEndian.Uint64(vv.Version.Token[:8])
		if seen[birth] || birth >= mark {
			t.Fatalf("birth %d was issued twice or is not below the mark %d", birth, mark)
		}
		seen[birth] = true
	}
}

func itoa(i int) string {
	var b [8]byte
	n := len(b)
	for {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
		if i == 0 {
			return string(b[n:])
		}
	}
}

// Every bound Validate states is enforced, and Open refuses what it refuses
// before touching the directory.
func TestValidateRefusesEachBound(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	base := pebble.Config{Dir: dir}
	for name, adjust := range map[string]func(*pebble.Config){
		"NoDir":          func(c *pebble.Config) { c.Dir = "" },
		"NegativeKey":    func(c *pebble.Config) { c.MaxKeyBytes = -1 },
		"HugeKey":        func(c *pebble.Config) { c.MaxKeyBytes = 1 << 30 },
		"NegativeValue":  func(c *pebble.Config) { c.MaxValueBytes = -1 },
		"HugeValue":      func(c *pebble.Config) { c.MaxValueBytes = 1 << 40 },
		"NoSyncReadOnly": func(c *pebble.Config) { c.NoSync, c.ReadOnly = true, true },
	} {
		cfg := base
		adjust(&cfg)
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: Validate returned %v", name, err)
		}
		if _, err := pebble.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: Open returned %v", name, err)
		}
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Error("a refused configuration created the directory")
	}
}

// Open reports what stopped it: a cancelled context, a path that is a file,
// and a read-only open of a directory that holds no database.
func TestOpenReportsWhatStoppedIt(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := pebble.Open(ctx, pebble.Config{Dir: filepath.Join(dir, "a")}); !errors.Is(err, context.Canceled) {
		t.Errorf("Open with a cancelled context returned %v", err)
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]pebble.Config{
		"AFile":         {Dir: file},
		"ReadOnlyEmpty": {Dir: filepath.Join(dir, "empty"), ReadOnly: true},
	} {
		_, err := pebble.Open(t.Context(), cfg)
		var oe *iqkvs.OpError
		if !errors.As(err, &oe) || oe.Operation != iqkvs.OpOpen || oe.Kind != iqkvs.KindNotAvailable {
			t.Errorf("%s: Open returned %v", name, err)
		}
	}
}

// checkers counts the goroutines of Pebble's filesystem disk-health checkers:
// one for each checked filesystem that has timed a change to the filesystem
// (a MkdirAll, Create, Link, Remove, RemoveAll, Rename or ReuseForWrite, or a
// directory's Sync) and has not been closed since. Opening a file does not
// start one. Pebble's Open, unless it is read-only, first creates its
// directory with a MkdirAll, which starts one even when the MkdirAll fails,
// as it does on a path that is a file. The checkers Pebble runs for each file
// it creates are not counted.
func checkers() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return bytes.Count(buf[:n], []byte("diskHealthCheckingFS).startTickerLocked.func1"))
		}
		buf = make([]byte, 2*len(buf))
	}
}

// settledCheckers counts the disk-health checkers once those told to stop
// have returned. Closing a checker's filesystem hands its goroutine the stop
// and returns, and the goroutine returns a moment later, so the count waits,
// for up to two seconds, until it is no more than want.
func settledCheckers(want int) int {
	n := checkers()
	for deadline := time.Now().Add(2 * time.Second); n > want && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
		n = checkers()
	}
	return n
}

// An Open that fails leaves nothing running, whether the path is a file,
// another store holds the directory, or the birth record is corrupt, and a
// store that closes stops what it started: the disk-health checker Pebble
// runs over the directory's filesystem is stopped on every path.
func TestAFailedOpenLeavesNothingRunning(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	corrupt := filepath.Join(dir, "corrupt")
	s, err := pebble.Open(t.Context(), pebble.Config{Dir: corrupt})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DB().Set([]byte("mbirth"), []byte{1, 2, 3}, pdb.Sync); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	held := filepath.Join(dir, "held")
	open(t, func(c *pebble.Config) { c.Dir = held })

	// The held store is the only one open, and its checker is running: a
	// count of none would mean the count cannot see a checker at all.
	if n := settledCheckers(1); n != 1 {
		t.Fatalf("with one store open, %d disk-health checkers are running", n)
	}
	for range 3 {
		if _, err := pebble.Open(t.Context(), pebble.Config{Dir: file}); err == nil {
			t.Fatal("Open of a file opened a store")
		}
		if _, err := pebble.Open(t.Context(), pebble.Config{Dir: held}); !errors.Is(err, iqkvs.ErrConflict) {
			t.Fatalf("Open of a held directory returned %v, want ErrConflict", err)
		}
		if _, err := pebble.Open(t.Context(), pebble.Config{Dir: corrupt}); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Fatalf("Open over a corrupt birth record returned %v, want ErrCorrupt", err)
		}
		s, err := pebble.Open(t.Context(), pebble.Config{Dir: filepath.Join(dir, "closed")})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if n := settledCheckers(1); n != 1 {
		t.Errorf("after nine failed Opens and three closed stores, %d disk-health checkers are running, want only the open store's one", n)
	}
}

// A connection string's options reach the store, and a value that is not of
// the option's type is refused.
func TestConnectionStringOptions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	u, err := dsn.Parse("pebble://" + dsnPath(dir) + "?maxkey=64&maxvalue=1KiB&name=local")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pebble.ConfigFromDSN(u)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxKeyBytes != 64 || cfg.MaxValueBytes != 1024 || cfg.Name != "local" {
		t.Errorf("the connection string gave %+v", cfg)
	}
	st, err := pebble.OpenDSN(t.Context(), u)
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(st)
	if got := iqkvs.Inspect(st).Implementation; !strings.HasPrefix(got, "local: ") {
		t.Errorf("a named store's implementation is %q", got)
	}
	if err := st.Set(t.Context(), "k", make([]byte, 1025)); !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Errorf("a value over maxvalue returned %v", err)
	}
	if err := st.Set(t.Context(), strings.Repeat("k", 65), nil); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("a key over maxkey returned %v", err)
	}
	for _, bad := range []string{"nosync=perhaps", "readonly=perhaps", "maxkey=many", "maxvalue=lots"} {
		u, err := dsn.Parse("pebble://" + dsnPath(dir) + "?" + bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pebble.ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v", bad, err)
		}
		if st, err := pebble.OpenDSN(t.Context(), u); err == nil {
			_ = iqkvs.Close(st)
			t.Errorf("OpenDSN opened a store from %s", bad)
		}
	}
}

// A reverse scan longer than a page reads each page below the last key of
// the one before, and an iterator can be closed early.
func TestReverseScansInPages(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	items := make([]iqkvs.SetItem, 300)
	want := make([]string, len(items))
	for i := range items {
		key := "k" + strings.Repeat("0", 4-len(itoa(i))) + itoa(i)
		items[i] = iqkvs.SetItem{Key: key, Value: []byte("v")}
		want[len(items)-1-i] = key
	}
	if err := s.SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	var got []string
	for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, k)
	}
	if !slices.Equal(got, want) {
		t.Errorf("a reverse scan returned %s", listDiff(got, want))
	}
	it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatal(err)
	}
	if next := it.Next(ctx); !next || it.Key() != "k0000" || it.Version().IsZero() {
		t.Fatalf("the iterator advanced %v to the first key %v, with a zero version %v", next, it.Key() == "k0000", it.Version().IsZero())
	}
	if err := it.Close(); err != nil || it.Next(ctx) || it.Err() != nil {
		t.Errorf("an iterator closed early returned %v, advanced, or reported %v", err, it.Err())
	}
}

// A scan whose context is cancelled stops with the cancellation, having
// yielded what it had.
func TestAScanStopsWhenItsContextIsCancelled(t *testing.T) {
	s := open(t)
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(t.Context(), k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var keys []string
	var final error
	for e, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			final = err
			break
		}
		keys = append(keys, e.Key)
		cancel()
	}
	if !slices.Equal(keys, []string{"a"}) || !errors.Is(final, context.Canceled) {
		t.Errorf("a scan cancelled after its first entry yielded %s and ended with %v", listDiff(keys, []string{"a"}), final)
	}
}

// The convenience reads return what Get does, and a versioned read of a key
// with an expiry carries it.
func TestConvenienceReadsAndExpiry(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	if err := s.SetTTL(ctx, "k", []byte("v"), time.Hour); err != nil {
		t.Fatal(err)
	}
	if got, found, err := s.GetString(ctx, "k"); err != nil || !found || got != "v" {
		t.Errorf("GetString returned %s, found %v, %v", valueDiff([]byte(got), []byte("v")), found, err)
	}
	if got, found, err := s.Append(ctx, "k", []byte("pre-")); err != nil || !found || string(got) != "pre-v" {
		t.Errorf("Append returned %s, found %v, %v", valueDiff(got, []byte("pre-v")), found, err)
	}
	vv, found, err := s.GetVersioned(ctx, "k")
	if err != nil || !found {
		t.Fatalf("GetVersioned returned %v, %v", found, err)
	}
	if until := time.Until(vv.ExpiresAt); until <= 59*time.Minute || until > time.Hour {
		t.Errorf("a key written to expire in an hour reports an expiry %v away", until)
	}
}

// A store with a logger says when it opens and closes, New opens the same
// store, the escape hatches return the database, and every operation after
// Close is refused as closed.
func TestLifecycleAndEscapeHatches(t *testing.T) {
	var buf bytes.Buffer
	ms, err := pebble.New(t.Context(), pebble.Config{
		Dir: filepath.Join(t.TempDir(), "db"), Logger: slog.New(slog.NewTextHandler(&buf, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	s := ms.(*pebble.Store)
	if db, ok := s.Unwrap().(*pdb.DB); !ok || db != s.DB() {
		t.Errorf("Unwrap returned %T, not the store's database", s.Unwrap())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "opened a pebble store") || !strings.Contains(out, "closed a pebble store") {
		t.Errorf("the log does not say the store opened and closed:\n%s", out)
	}
	for name, run := range map[string]func() error{
		"Ping":       func() error { return s.Ping(t.Context()) },
		"Flush":      func() error { return s.Flush(t.Context()) },
		"Sweep":      func() error { _, err := s.Sweep(t.Context()); return err },
		"Expiration": func() error { _, err := s.Expiration(t.Context(), "k"); return err },
		"Snapshot":   func() error { _, err := s.Snapshot(t.Context()); return err },
	} {
		if err := run(); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s after Close returned %v", name, err)
		}
	}
}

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
