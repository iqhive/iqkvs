package bbolt_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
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

// The results are appended: what dst held stays, and the position a batch error
// names is the key's and not the result's.
func TestGetManyAppends(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	earlier := iqkvs.GetResult{Key: "a", Err: errors.New("an earlier failure")}
	keys := []string{"a", strings.Repeat("k", 1<<16), "absent", "a"}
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
