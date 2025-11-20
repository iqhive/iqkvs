package bbolt_test

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	berrors "go.etcd.io/bbolt/errors"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// open returns a store over a fresh file, closed when the test ends.
func open(t testing.TB, adjust ...func(*bbolt.Config)) *bbolt.Store {
	t.Helper()
	cfg := bbolt.Config{Path: filepath.Join(t.TempDir(), "data.db"), CreateBucket: true, NoSync: true}
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := bbolt.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *bbolt.Config) { c.Clock = clock })
	}, kvtest.WithClock(clock))
}

// The durable configuration, which is what a caller gets by default. The run
// above turns NoSync on to keep the suite quick; this one holds the default to
// the same contract.
func TestConformanceSyncing(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *bbolt.Config) { c.Clock = clock; c.NoSync = false })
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
				return wrap(open(t, func(c *bbolt.Config) { c.Clock = clock }))
			}, kvtest.WithClock(clock))
		})
	}
}

// Two stores on one file would each believe they were the only writer.
func TestSecondOpenIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	first, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, CreateBucket: true})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	started := time.Now()
	_, err = bbolt.Open(t.Context(), bbolt.Config{Path: path, LockTimeout: 50 * time.Millisecond})
	if !errors.Is(err, iqkvs.ErrConflict) {
		t.Fatalf("a second open returned %v, want ErrConflict", err)
	}
	// bbolt's own error survives the portable one, for a caller who asks.
	if !errors.Is(err, berrors.ErrTimeout) {
		t.Errorf("bbolt's timeout is not in the chain: %v", err)
	}
	if time.Since(started) > 5*time.Second {
		t.Errorf("the refusal took %v; the lock timeout is what bounds it", time.Since(started))
	}
}

// the read-only diagnostics rule: construction opens what exists and provisions nothing a caller
// did not ask for.
func TestAMissingBucketIsRefusedUnlessCreationWasAsked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	if _, err := bbolt.Open(t.Context(), bbolt.Config{Path: path}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("opening a file with no bucket returned %v, want ErrInvalidArgument", err)
	}
	s, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, CreateBucket: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s, err = bbolt.Open(t.Context(), bbolt.Config{Path: path})
	if err != nil {
		t.Fatalf("reopening a file whose bucket now exists: %v", err)
	}
	_ = s.Close()
}

func TestDataSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	s, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, CreateBucket: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	counter, _ := iqkvs.FeaturesOf(s).Counter()
	if _, err := counter.Increment(t.Context(), "n", 41, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = bbolt.Open(t.Context(), bbolt.Config{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	value, found, err := s.Get(t.Context(), "k")
	if err != nil || !found || string(value) != "v" {
		t.Errorf("after reopening: %q %v %v", value, found, err)
	}
	counter, _ = iqkvs.FeaturesOf(s).Counter()
	if n, err := counter.Increment(t.Context(), "n", 1, 0); err != nil || n != 42 {
		t.Errorf("the counter after reopening is %d, %v", n, err)
	}
}

// A version token from a key's first life must not match its second. The birth
// comes from the bucket's persistent sequence, so this holds across a reopen
// too, which is the case a process-local counter would get wrong.
func TestVersionsDoNotRepeatAfterDeletionOrReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	s, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, CreateBucket: true})
	if err != nil {
		t.Fatal(err)
	}
	vr, _ := iqkvs.FeaturesOf(s).VersionedReader()
	if err := s.Set(t.Context(), "k", []byte("first")); err != nil {
		t.Fatal(err)
	}
	first, _, err := vr.GetVersioned(t.Context(), "k")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(t.Context(), "k"); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s, err = bbolt.Open(t.Context(), bbolt.Config{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Set(t.Context(), "k", []byte("second")); err != nil {
		t.Fatal(err)
	}
	cas, _ := iqkvs.FeaturesOf(s).CompareAndSwapper()
	swapped, _, err := cas.CompareAndSwap(t.Context(), "k", first.Version, []byte("third"), iqkvs.WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if swapped {
		t.Error("a token from the key's first life swapped its second")
	}
}

// Clear empties the store's own bucket and leaves the rest of the file alone.
func TestClearLeavesOtherBuckets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	a, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, Bucket: "a", CreateBucket: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Set(t.Context(), "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := a.DB().Update(func(tx *boltTx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put([]byte("other"), []byte("untouched"))
	}); err != nil {
		t.Fatal(err)
	}
	clearer, _ := iqkvs.FeaturesOf(a).Clearer()
	if err := clearer.Clear(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := a.Get(t.Context(), "k"); found {
		t.Error("Clear left the store's own key")
	}
	var other []byte
	_ = a.DB().View(func(tx *boltTx) error {
		other = append(other, tx.Bucket([]byte("b")).Get([]byte("other"))...)
		return nil
	})
	if string(other) != "untouched" {
		t.Errorf("Clear reached another bucket: %q", other)
	}
	_ = a.Close()
}

// A value written through the escape hatch is not an envelope, and is refused
// as corrupt rather than served as though this driver had written it.
func TestAForeignValueIsCorruptRatherThanAValue(t *testing.T) {
	s := open(t)
	if err := s.DB().Update(func(tx *boltTx) error {
		return tx.Bucket([]byte(bbolt.DefaultBucket)).Put([]byte("foreign"), []byte("raw bytes"))
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Get(t.Context(), "foreign"); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("reading a foreign value returned %v, want ErrCorrupt", err)
	}
	// And it is replaceable, because refusing to overwrite it would leave a key
	// nothing can repair.
	if err := s.Set(t.Context(), "foreign", []byte("mine")); err != nil {
		t.Fatal(err)
	}
	if v, _, err := s.Get(t.Context(), "foreign"); err != nil || string(v) != "mine" {
		t.Errorf("after overwriting: %q %v", v, err)
	}
}

func TestSweepRemovesOnlyExpiredRecords(t *testing.T) {
	clock := kvtest.NewClock()
	s := open(t, func(c *bbolt.Config) { c.Clock = clock })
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
		"paged":          {iqkvs.ScanOptions{Unbounded: true, BatchSize: 2}, "a,b1,b2,b3,c"},
		"paged reverse":  {iqkvs.ScanOptions{Unbounded: true, BatchSize: 2, Direction: iqkvs.Reverse}, "c,b3,b2,b1,a"},
	} {
		if got := collect(tc.o); got != tc.want {
			t.Errorf("%s: got %s, want %s", name, got, tc.want)
		}
	}
}

// The reason a scan is paged: a write from inside the loop over a scan must
// not deadlock against the scan's own read transaction.
func TestAWriteInsideAScanDoesNotDeadlock(t *testing.T) {
	s := open(t)
	for i := range 600 {
		if err := s.Set(t.Context(), "k"+string(rune('a'+i%26))+strings.Repeat("x", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for k, err := range s.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true}) {
			if err != nil {
				t.Error(err)
				return
			}
			if err := s.Set(t.Context(), k, []byte(strings.Repeat("grow", 256))); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("writing from inside a scan deadlocked")
	}
}

func TestEmptyKeyIsRefusedBeforeTheTransaction(t *testing.T) {
	s := open(t)
	if err := s.Set(t.Context(), "", []byte("v")); !errors.Is(err, iqkvs.ErrInvalidKey) {
		t.Errorf("an empty key returned %v, want ErrInvalidKey", err)
	}
}

func TestReadOnlyRefusesWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	s, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, CreateBucket: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	ro, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, ReadOnly: true})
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
	if d := open(t, func(c *bbolt.Config) { c.NoSync = false }).Descriptor(); d.Durability != iqkvs.Fsynced {
		t.Errorf("the default durability is %v", d.Durability)
	}
	if d := open(t).Descriptor(); d.Durability != iqkvs.OSBuffered {
		t.Errorf("with NoSync the durability is %v", d.Durability)
	}
}

func TestConnectionStrings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data.db")
	r := dsn.NewRegistry()
	if err := bbolt.Register(r); err != nil {
		t.Fatal(err)
	}
	s, err := r.Open(t.Context(), "bbolt://"+dsnPath(path)+"?bucket=cache&create=true&nosync=true")
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(s)
	if d := iqkvs.Inspect(s); d.Durability != iqkvs.OSBuffered {
		t.Errorf("nosync=true in the string gave %v", d.Durability)
	}
	if _, err := r.Open(t.Context(), "bbolt://somehost/data.db"); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a host in the string returned %v", err)
	}
	if _, err := r.Open(t.Context(), "bbolt://"+dsnPath(path)+"?bukket=x"); err == nil ||
		!strings.Contains(err.Error(), "bucket") {
		t.Errorf("a misspelt parameter returned %v, want a suggestion", err)
	}
}

// A drive is written after the slash that ends the authority, and the slash is
// dropped only where a drive is a thing a path can have. Anywhere else "C:" is
// an ordinary directory name and the path is kept as written.
func TestADriveFollowsTheAuthority(t *testing.T) {
	drivePath := "/C:/data/app.db"
	if runtime.GOOS == "windows" {
		drivePath = "C:/data/app.db"
	}
	for _, c := range []struct{ raw, path string }{
		{"bbolt:///C:/data/app.db", drivePath},
		{"bbolt:///var/lib/app/data.db", "/var/lib/app/data.db"},
		{"bbolt://./data.db", "./data.db"},
	} {
		u, err := dsn.Parse(c.raw)
		if err != nil {
			t.Fatalf("Parse(%q): %v", c.raw, err)
		}
		cfg, err := bbolt.ConfigFromDSN(u)
		if err != nil {
			t.Errorf("%q: %v", c.raw, err)
			continue
		}
		if cfg.Path != c.path {
			t.Errorf("%q: Path = %q, want %q", c.raw, cfg.Path, c.path)
		}
	}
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
