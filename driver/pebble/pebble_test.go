package pebble_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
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
