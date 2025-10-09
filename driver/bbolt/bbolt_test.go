package bbolt_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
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
	run  func(ctx context.Context, s *bbolt.Store, key string) error
}

// keyedOperations is every operation on one key that refuses a value it
// cannot decode, each as it would be called on a key holding a value. Set,
// SetString and SetTTL read the previous record only to carry its birth and
// version forward, and overwrite one they cannot decode, as SetMany,
// AtomicSetMany and a transaction's Set do; Delete removes the key without
// reading it. They are left out.
func keyedOperations() []keyed {
	v := []byte("v")
	version := iqkvs.Version{Driver: "bbolt", Token: make([]byte, 16)}
	return []keyed{
		{"Get", func(ctx context.Context, s *bbolt.Store, k string) error { _, _, err := s.Get(ctx, k); return err }},
		{"GetString", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, _, err := s.GetString(ctx, k)
			return err
		}},
		{"Append", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, _, err := s.Append(ctx, k, nil)
			return err
		}},
		{"View", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, err := s.View(ctx, k, func([]byte) error { return nil })
			return err
		}},
		{"Exists", func(ctx context.Context, s *bbolt.Store, k string) error { _, err := s.Exists(ctx, k); return err }},
		{"Touch", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, err := s.Touch(ctx, k, time.Hour)
			return err
		}},
		{"Persist", func(ctx context.Context, s *bbolt.Store, k string) error { _, err := s.Persist(ctx, k); return err }},
		{"GetAndTouch", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, _, err := s.GetAndTouch(ctx, k, time.Hour)
			return err
		}},
		{"Expiration", func(ctx context.Context, s *bbolt.Store, k string) error { _, err := s.Expiration(ctx, k); return err }},
		{"Create", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, err := s.Create(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Replace", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, err := s.Replace(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"GetVersioned", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, _, err := s.GetVersioned(ctx, k)
			return err
		}},
		{"Revision", func(ctx context.Context, s *bbolt.Store, k string) error { _, _, err := s.Revision(ctx, k); return err }},
		{"CompareAndSwap", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, _, err := s.CompareAndSwap(ctx, k, version, v, iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndDelete", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, err := s.CompareAndDelete(ctx, k, version)
			return err
		}},
		{"CompareAndSwapValue", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, err := s.CompareAndSwapValue(ctx, k, v, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, _, err := s.Swap(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Increment", func(ctx context.Context, s *bbolt.Store, k string) error {
			_, err := s.Increment(ctx, k, 1, 0)
			return err
		}},
		{"GetMany", func(ctx context.Context, s *bbolt.Store, k string) error {
			res, err := s.GetMany(ctx, []string{k}, nil)
			if err == nil && len(res) == 1 {
				err = res[0].Err
			}
			return err
		}},
		{"TxnGet", func(ctx context.Context, s *bbolt.Store, k string) error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { _, _, err := tx.Get(k); return err })
		}},
	}
}

// writeForeign stores bytes this driver did not write under key, through the
// escape hatch, and returns them.
func writeForeign(t *testing.T, s *bbolt.Store, key string) []byte {
	t.Helper()
	raw := []byte("not an envelope")
	if err := s.DB().Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(bbolt.DefaultBucket)).Put([]byte(key), raw)
	}); err != nil {
		t.Fatal(err)
	}
	return raw
}

func rawValue(t *testing.T, s *bbolt.Store, key string) []byte {
	t.Helper()
	var out []byte
	if err := s.DB().View(func(tx *bolt.Tx) error {
		out = bytes.Clone(tx.Bucket([]byte(bbolt.DefaultBucket)).Get([]byte(key)))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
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

	// The enumerations and the counts read every value, and refuse too.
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

// A key the store would refuse is refused by every operation that names a
// key, batches and transactions included, before anything is written.
func TestAnEmptyKeyIsRefusedByEveryOperation(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	ops := append(keyedOperations(),
		keyed{"Set", func(ctx context.Context, s *bbolt.Store, k string) error { return s.Set(ctx, k, []byte("v")) }},
		keyed{"SetString", func(ctx context.Context, s *bbolt.Store, k string) error { return s.SetString(ctx, k, "v") }},
		keyed{"SetTTL", func(ctx context.Context, s *bbolt.Store, k string) error {
			return s.SetTTL(ctx, k, []byte("v"), time.Hour)
		}},
		keyed{"Delete", func(ctx context.Context, s *bbolt.Store, k string) error { return s.Delete(ctx, k) }},
		keyed{"SetMany", func(ctx context.Context, s *bbolt.Store, k string) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("v")}})
		}},
		keyed{"DeleteMany", func(ctx context.Context, s *bbolt.Store, k string) error { return s.DeleteMany(ctx, []string{k}) }},
		keyed{"AtomicSetMany", func(ctx context.Context, s *bbolt.Store, k string) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "fine", Value: []byte("v")}, {Key: k, Value: []byte("v")}})
		}},
		keyed{"AtomicDeleteMany", func(ctx context.Context, s *bbolt.Store, k string) error {
			return s.AtomicDeleteMany(ctx, []string{"fine", k})
		}},
		keyed{"TxnSet", func(ctx context.Context, s *bbolt.Store, k string) error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(k, []byte("v"), iqkvs.WriteOptions{}) })
		}},
		keyed{"TxnDelete", func(ctx context.Context, s *bbolt.Store, k string) error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Delete(k) })
		}},
	)
	for _, op := range ops {
		if err := op.run(ctx, s, ""); !errors.Is(err, iqkvs.ErrInvalidKey) {
			t.Errorf("%s of the empty key returned %v, want ErrInvalidKey", op.name, err)
		}
	}
	if n, err := s.Len(ctx); err != nil || n != 0 {
		t.Errorf("the refused operations left %d keys, %v", n, err)
	}
}

// A transaction whose context is cancelled while it runs is rolled back.
func TestATransactionCancelledWhileRunningIsRolledBack(t *testing.T) {
	s := open(t)
	ctx, cancel := context.WithCancel(t.Context())
	err := s.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("k", []byte("v"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("a transaction cancelled before its commit returned %v", err)
	}
	if _, found, err := s.Get(t.Context(), "k"); found || err != nil {
		t.Errorf("a rolled-back transaction's write is visible: %v, %v", found, err)
	}
}

// Every bound Validate states is enforced, and Open refuses what it refuses.
func TestValidateRefusesEachBound(t *testing.T) {
	dir := t.TempDir()
	base := bbolt.Config{Path: filepath.Join(dir, "data.db")}
	for name, adjust := range map[string]func(*bbolt.Config){
		"LongBucket":      func(c *bbolt.Config) { c.Bucket = strings.Repeat("b", 1<<16) },
		"NegativeLock":    func(c *bbolt.Config) { c.LockTimeout = -time.Second },
		"NoSyncReadOnly":  func(c *bbolt.Config) { c.NoSync, c.ReadOnly = true, true },
		"NegativeMaximum": func(c *bbolt.Config) { c.MaxValueBytes = -1 },
	} {
		cfg := base
		adjust(&cfg)
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: Validate returned %v", name, err)
		}
		if _, err := bbolt.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: Open returned %v", name, err)
		}
	}
	if _, err := os.Stat(base.Path); !errors.Is(err, os.ErrNotExist) {
		t.Error("a refused configuration created the file")
	}
}

// Open reports what stopped it: a cancelled context, a path that is a
// directory, and a read-only file with no bucket.
func TestOpenReportsWhatStoppedIt(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := bbolt.Open(ctx, bbolt.Config{Path: filepath.Join(dir, "a.db"), CreateBucket: true}); !errors.Is(err, context.Canceled) {
		t.Errorf("Open with a cancelled context returned %v", err)
	}

	_, err := bbolt.Open(t.Context(), bbolt.Config{Path: dir, CreateBucket: true})
	var oe *iqkvs.OpError
	if !errors.As(err, &oe) || oe.Operation != iqkvs.OpOpen || oe.Kind != iqkvs.KindNotAvailable {
		t.Errorf("Open of a directory returned %v", err)
	}

	path := filepath.Join(dir, "b.db")
	s, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, Bucket: "other", CreateBucket: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if _, err := bbolt.Open(t.Context(), bbolt.Config{Path: path, ReadOnly: true, CreateBucket: true}); err == nil {
		t.Error("a read-only store created a bucket")
	}
}

// A connection string's options reach the store, and a value that is not of
// the option's type is refused.
func TestConnectionStringOptions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	u, err := dsn.Parse("bbolt://" + dsnPath(path) + "?bucket=cache&create=true&locktimeout=2s&maxvalue=1KiB&name=local")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := bbolt.ConfigFromDSN(u)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Bucket != "cache" || !cfg.CreateBucket || cfg.LockTimeout != 2*time.Second || cfg.MaxValueBytes != 1024 || cfg.Name != "local" {
		t.Errorf("the connection string gave %+v", cfg)
	}
	st, err := bbolt.OpenDSN(t.Context(), u)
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
	for _, bad := range []string{"create=perhaps", "nosync=perhaps", "readonly=perhaps", "locktimeout=soon", "maxvalue=lots"} {
		u, err := dsn.Parse("bbolt://" + dsnPath(path) + "?" + bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bbolt.ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v", bad, err)
		}
	}
}

// A reverse scan bounded above starts at the last key below the bound,
// whether or not a key sits at it, and a forward scan stops at its end.
func TestReverseScansFromAnUpperBound(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := s.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	keys := func(o iqkvs.ScanOptions) []string {
		var out []string
		for k, err := range s.Keys(ctx, o) {
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, k)
		}
		return out
	}
	for i, tc := range []struct {
		o    iqkvs.ScanOptions
		want []string
	}{
		{iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse, End: "zz"}, []string{"d", "c", "b", "a"}},
		{iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse, End: "c"}, []string{"b", "a"}},
		{iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse, End: "zz", BatchSize: 1}, []string{"d", "c", "b", "a"}},
		{iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse, Start: "b", BatchSize: 1}, []string{"d", "c", "b"}},
		{iqkvs.ScanOptions{Unbounded: true, End: "c", BatchSize: 1}, []string{"a", "b"}},
	} {
		if got := keys(tc.o); !slices.Equal(got, tc.want) {
			t.Errorf("scan %d (%v, batch size %d) returned %s", i, tc.o.Direction, tc.o.BatchSize, listDiff(got, tc.want))
		}
	}

	it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatal(err)
	}
	if next := it.Next(ctx); !next || it.Key() != "a" || it.Version().IsZero() {
		t.Fatalf("the iterator advanced %v to the first key %v, with a zero version %v", next, it.Key() == "a", it.Version().IsZero())
	}
	if err := it.Close(); err != nil || it.Next(ctx) || it.Err() != nil {
		t.Errorf("an iterator closed early returned %v, advanced, or reported %v", err, it.Err())
	}
}

// A scan whose context is cancelled between pages stops with the
// cancellation, having yielded the page it had.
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
	for e, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, BatchSize: 1}) {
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

// A store with a logger says when it opens and closes, New opens the same
// store, the escape hatches return the database, Flush syncs it, and every
// operation after Close is refused as closed.
func TestLifecycleAndEscapeHatches(t *testing.T) {
	var buf bytes.Buffer
	ms, err := bbolt.New(t.Context(), bbolt.Config{
		Path: filepath.Join(t.TempDir(), "data.db"), CreateBucket: true,
		Logger: slog.New(slog.NewTextHandler(&buf, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	s := ms.(*bbolt.Store)
	if db, ok := s.Unwrap().(*bolt.DB); !ok || db != s.DB() {
		t.Errorf("Unwrap returned %T, not the store's database", s.Unwrap())
	}
	if err := s.Flush(t.Context()); err != nil {
		t.Errorf("Flush returned %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "opened a bbolt store") || !strings.Contains(out, "closed a bbolt store") {
		t.Errorf("the log does not say the store opened and closed:\n%s", out)
	}
	for name, run := range map[string]func() error{
		"Ping":        func() error { return s.Ping(t.Context()) },
		"Flush":       func() error { return s.Flush(t.Context()) },
		"Exists":      func() error { _, err := s.Exists(t.Context(), "k"); return err },
		"GetAndTouch": func() error { _, _, err := s.GetAndTouch(t.Context(), "k", time.Hour); return err },
		"Expiration":  func() error { _, err := s.Expiration(t.Context(), "k"); return err },
	} {
		if err := run(); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s after Close returned %v", name, err)
		}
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
	if got, found, err := s.GetString(ctx, "absent"); err != nil || found || got != "" {
		t.Errorf("GetString of a miss returned %d bytes, found %v, %v", len(got), found, err)
	}
}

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
