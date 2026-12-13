package pebble_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	pdb "github.com/cockroachdb/pebble/v2"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
	"github.com/iqhive/iqkvs/dsn"
)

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

// The results are appended: what dst held stays, and the position a batch error
// names is the key's and not the result's.
func TestGetManyAppends(t *testing.T) {
	s := open(t, func(c *pebble.Config) { c.MaxKeyBytes = 8 })
	ctx := t.Context()
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	earlier := iqkvs.GetResult{Key: "a", Err: errors.New("an earlier failure")}
	keys := []string{"a", "a key too long", "absent", "a"}
	got, err := s.GetMany(ctx, keys, []iqkvs.GetResult{earlier})
	var be *iqkvs.BatchError
	if !errors.As(err, &be) || !slices.Equal(be.Indexes, []int{1}) {
		t.Errorf("a batch whose second key is bad returned %v", err)
	}
	if len(got) != 1+len(keys) {
		t.Fatalf("GetMany of %d keys after one result returned %d", len(keys), len(got))
	}
	if got[0].Key != earlier.Key || !errors.Is(got[0].Err, earlier.Err) || got[0].Found {
		t.Error("GetMany changed a result dst already held")
	}
	for i, r := range got[1:] {
		if hit := keys[i] == "a"; r.Key != keys[i] || r.Found != hit || (hit && string(r.Value) != "1") {
			t.Errorf("result %d is for the wrong key or has the wrong value: found %v", i, r.Found)
		}
		if (r.Err != nil) != (i == 1) {
			t.Errorf("result %d carries the error %v", i, r.Err)
		}
	}
}
