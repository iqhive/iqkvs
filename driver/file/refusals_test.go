package file_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/file"
)

// valueDiff describes a value read back against the one expected by their
// lengths and whether they are equal, so that a failure message carries no
// value.
func valueDiff(got, want []byte) string {
	return fmt.Sprintf("%d bytes (want %d, equal %v)", len(got), len(want), bytes.Equal(got, want))
}

// operation is one call of the store on one key, reporting the error it
// returned, whether the call writes, and whether it refuses a damaged file as
// corrupt.
type operation struct {
	name          string
	writes        bool
	refusesDamage bool
	run           func(ctx context.Context, s *file.Store, key string) error
}

func firstErr[T any](seq func(func(T, error) bool)) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

// operations is every operation of the store on one key, each naming the one
// given. Set, SetString and SetTTL read the key's file only to carry its birth
// and version forward, and overwrite a damaged one, and Delete removes the
// file without reading it, so they do not refuse damage. The operations over
// the whole store and the batches are in storeWide, and Ping in ping.
func operations() []operation {
	v := []byte("v")
	version := iqkvs.Version{Driver: "file", Token: make([]byte, 16)}
	return []operation{
		{"Get", false, true, func(ctx context.Context, s *file.Store, k string) error { _, _, err := s.Get(ctx, k); return err }},
		{"GetString", false, true, func(ctx context.Context, s *file.Store, k string) error {
			_, _, err := s.GetString(ctx, k)
			return err
		}},
		{"Append", false, true, func(ctx context.Context, s *file.Store, k string) error {
			_, _, err := s.Append(ctx, k, nil)
			return err
		}},
		{"View", false, true, func(ctx context.Context, s *file.Store, k string) error {
			_, err := s.View(ctx, k, func([]byte) error { return nil })
			return err
		}},
		{"Exists", false, true, func(ctx context.Context, s *file.Store, k string) error { _, err := s.Exists(ctx, k); return err }},
		{"Expiration", false, true, func(ctx context.Context, s *file.Store, k string) error {
			_, err := s.Expiration(ctx, k)
			return err
		}},
		{"GetVersioned", false, true, func(ctx context.Context, s *file.Store, k string) error {
			_, _, err := s.GetVersioned(ctx, k)
			return err
		}},
		{"Revision", false, true, func(ctx context.Context, s *file.Store, k string) error {
			_, _, err := s.Revision(ctx, k)
			return err
		}},
		{"Touch", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, err := s.Touch(ctx, k, time.Hour)
			return err
		}},
		{"Persist", true, true, func(ctx context.Context, s *file.Store, k string) error { _, err := s.Persist(ctx, k); return err }},
		{"GetAndTouch", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, _, err := s.GetAndTouch(ctx, k, time.Hour)
			return err
		}},
		{"Create", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, err := s.Create(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Replace", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, err := s.Replace(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndSwap", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, _, err := s.CompareAndSwap(ctx, k, version, v, iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndDelete", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, err := s.CompareAndDelete(ctx, k, version)
			return err
		}},
		{"CompareAndSwapValue", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, err := s.CompareAndSwapValue(ctx, k, v, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, _, err := s.Swap(ctx, k, v, iqkvs.WriteOptions{})
			return err
		}},
		{"Increment", true, true, func(ctx context.Context, s *file.Store, k string) error {
			_, err := s.Increment(ctx, k, 1, 0)
			return err
		}},
		{"Set", true, false, func(ctx context.Context, s *file.Store, k string) error { return s.Set(ctx, k, v) }},
		{"SetString", true, false, func(ctx context.Context, s *file.Store, k string) error { return s.SetString(ctx, k, "v") }},
		{"SetTTL", true, false, func(ctx context.Context, s *file.Store, k string) error {
			return s.SetTTL(ctx, k, v, time.Hour)
		}},
		{"Delete", true, false, func(ctx context.Context, s *file.Store, k string) error { return s.Delete(ctx, k) }},
	}
}

// storeWide is every operation that is not on one key: those over the whole
// store, and the batches, which are given the one key.
func storeWide() []operation {
	return append(wholeStore(), batches()...)
}

// wholeStore is every operation of the store over all of its keys.
func wholeStore() []operation {
	return []operation{
		{"Scan", false, true, func(ctx context.Context, s *file.Store, _ string) error {
			return firstErr(s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true}))
		}},
		{"Keys", false, true, func(ctx context.Context, s *file.Store, _ string) error {
			return firstErr(s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}))
		}},
		{"NewIterator", false, true, func(ctx context.Context, s *file.Store, _ string) error {
			it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true})
			if err != nil {
				return err
			}
			defer it.Close()
			for it.Next(ctx) {
			}
			return it.Err()
		}},
		{"Len", false, true, func(ctx context.Context, s *file.Store, _ string) error { _, err := s.Len(ctx); return err }},
		{"Bytes", false, true, func(ctx context.Context, s *file.Store, _ string) error { _, err := s.Bytes(ctx); return err }},
		{"LenPrefix", false, true, func(ctx context.Context, s *file.Store, _ string) error {
			_, err := s.LenPrefix(ctx, "")
			return err
		}},
		{"DeletePrefix", true, true, func(ctx context.Context, s *file.Store, _ string) error { return s.DeletePrefix(ctx, "p") }},
		{"Clear", true, true, func(ctx context.Context, s *file.Store, _ string) error { return s.Clear(ctx) }},
		{"Sweep", true, false, func(ctx context.Context, s *file.Store, _ string) error { _, err := s.Sweep(ctx); return err }},
		{"Flush", true, false, func(ctx context.Context, s *file.Store, _ string) error { return s.Flush(ctx) }},
	}
}

// ping is Ping, which names no key and neither reads nor writes one.
var ping = operation{"Ping", false, false, func(ctx context.Context, s *file.Store, _ string) error { return s.Ping(ctx) }}

// batches is every batch operation, each over the one key given.
func batches() []operation {
	return []operation{
		{"GetMany", false, true, func(ctx context.Context, s *file.Store, k string) error {
			res, err := s.GetMany(ctx, []string{k}, nil)
			if err == nil && len(res) == 1 {
				err = res[0].Err
			}
			return err
		}},
		{"SetMany", true, false, func(ctx context.Context, s *file.Store, k string) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("v")}})
		}},
		{"DeleteMany", true, false, func(ctx context.Context, s *file.Store, k string) error {
			return s.DeleteMany(ctx, []string{k})
		}},
	}
}

// Every operation of a closed store is refused as closed, and never
// classified as something a retry could fix.
func TestEveryOperationOfAClosedStoreIsRefused(t *testing.T) {
	s := open(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, op := range append(append(operations(), storeWide()...), ping) {
		err := op.run(t.Context(), s, "k")
		var oe *iqkvs.OpError
		if !errors.Is(err, iqkvs.ErrClosed) || !errors.As(err, &oe) || oe.Kind != iqkvs.KindClosed || oe.Retry != iqkvs.RetryNever {
			t.Errorf("%s after Close returned %v", op.name, err)
		}
	}
}

// Every operation with a context already cancelled is refused with the
// cancellation, before it touches a file.
func TestEveryOperationHonoursACancelledContext(t *testing.T) {
	s := open(t)
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, op := range append(append(operations(), storeWide()...), ping) {
		if err := op.run(ctx, s, "k"); !errors.Is(err, context.Canceled) {
			t.Errorf("%s with a cancelled context returned %v", op.name, err)
		}
	}
	if v, found, err := s.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("after the cancelled operations Get returned %s, found %v, %v", valueDiff(v, []byte("v")), found, err)
	}
}

// A key longer than the configured limit is refused by every operation that
// names one, before anything is written.
func TestALongKeyIsRefusedByEveryOperation(t *testing.T) {
	s := open(t, func(c *file.Config) { c.MaxKeyBytes = 8 })
	ops := append(operations(), batches()...)
	for _, op := range ops {
		if err := op.run(t.Context(), s, "nine-byte"); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
			t.Errorf("%s of a nine-byte key returned %v, want ErrKeyTooLarge", op.name, err)
		}
	}
	if n, err := s.Len(t.Context()); err != nil || n != 0 {
		t.Errorf("the refused operations left %d keys, %v", n, err)
	}
}

// A damaged file is corruption to every operation that needs what it holds,
// and none of them changes it; a Set, which replaces the value, repairs it.
func TestADamagedFileIsCorruptToEveryReader(t *testing.T) {
	dir := t.TempDir()
	s := open(t, func(c *file.Config) { c.Dir = dir })
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatal(err)
	}
	path := findDataFile(t, dir)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, op := range append(operations(), storeWide()...) {
		if !op.refusesDamage {
			continue
		}
		err := op.run(ctx, s, "k")
		var oe *iqkvs.OpError
		if !errors.Is(err, iqkvs.ErrCorrupt) || !errors.As(err, &oe) || oe.Kind != iqkvs.KindCorrupt {
			t.Errorf("%s of a damaged file returned %v, want ErrCorrupt", op.name, err)
		}
		if got, _ := os.ReadFile(path); !bytes.Equal(got, raw) {
			t.Fatalf("%s changed the damaged file", op.name)
		}
	}
	if err := s.Set(ctx, "k", []byte("again")); err != nil {
		t.Fatal(err)
	}
	if v, _, err := s.Get(ctx, "k"); err != nil || string(v) != "again" {
		t.Errorf("after a Set over a damaged file Get returned %s, %v", valueDiff(v, []byte("again")), err)
	}
}

// A store opened read-only refuses every operation that writes, as
// unsupported, and still answers every read.
func TestAReadOnlyStoreRefusesEveryWrite(t *testing.T) {
	dir := t.TempDir()
	rw := open(t, func(c *file.Config) { c.Dir = dir })
	if err := rw.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := rw.Close(); err != nil {
		t.Fatal(err)
	}
	ro := open(t, func(c *file.Config) { c.Dir, c.ReadOnly, c.Sync = dir, true, nil })
	for _, op := range append(operations(), storeWide()...) {
		err := op.run(t.Context(), ro, "k")
		switch {
		case op.writes && !errors.Is(err, iqkvs.ErrUnsupported):
			t.Errorf("%s on a read-only store returned %v, want ErrUnsupported", op.name, err)
		case !op.writes && err != nil:
			t.Errorf("%s on a read-only store returned %v", op.name, err)
		}
	}
	if v, found, err := ro.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("after the refused writes Get returned %s, found %v, %v", valueDiff(v, []byte("v")), found, err)
	}
}

// The convenience reads return what Get does, a versioned read of a key with
// an expiry carries it, and a miss is a miss.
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
	if until := time.Until(vv.ExpiresAt); until <= 59*time.Minute || until > time.Hour+time.Second {
		t.Errorf("a key written to expire in an hour reports an expiry %v away", until)
	}
	if got, found, err := s.Append(ctx, "absent", []byte("pre-")); err != nil || found || string(got) != "pre-" {
		t.Errorf("Append of a miss returned %s, found %v, %v", valueDiff(got, []byte("pre-")), found, err)
	}
	if got, found, err := s.GetString(ctx, "absent"); err != nil || found || got != "" {
		t.Errorf("GetString of a miss returned %d bytes, found %v, %v", len(got), found, err)
	}
}

// The results are appended: what dst held stays, and the position a batch error
// names is the key's and not the result's.
func TestGetManyAppends(t *testing.T) {
	s := open(t, func(c *file.Config) { c.MaxKeyBytes = 8 })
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
