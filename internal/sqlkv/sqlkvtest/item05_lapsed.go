package sqlkvtest

import (
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// item05Lapsed holds every read, scan and count to the rule that a lapsed row
// is invisible, and every write to the rule that a lapsed row is absent: it
// is reclaimed with a fresh life, so a token taken before the lapse matches
// nothing after it.
func item05Lapsed(t *testing.T, s Subject) {
	st, clock := s.open(t)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	ttlw, _ := f.TTLWriter()
	vr, _ := f.VersionedReader()
	cas, _ := f.CompareAndSwapper()
	cond, _ := f.ConditionalWriter()
	ex, _ := f.Exister()
	er, _ := f.ExpirationReader()
	sc, _ := f.Scanner()
	sz, _ := f.Sizer()
	br, _ := f.BatchReader()
	ctr, _ := f.Counter()
	to, _ := f.Toucher()
	pe, _ := f.Persister()
	if ttlw == nil || vr == nil || cas == nil || cond == nil || ex == nil || er == nil ||
		sc == nil || sz == nil || br == nil || ctr == nil || to == nil || pe == nil {
		t.Fatal("the store does not offer the v1 common set")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(ttlw.SetTTL(ctx, "a", []byte("old"), time.Second))
	must(st.Set(ctx, "b", []byte("vb")))
	_, err := ctr.Increment(ctx, "c", 5, time.Second)
	must(err)
	old, ok, err := vr.GetVersioned(ctx, "a")
	if err != nil || !ok {
		t.Fatalf("GetVersioned before the lapse: %v %v", ok, err)
	}
	must(ttlw.SetTTL(ctx, "d", []byte("old"), time.Second))
	oldD, _, err := vr.GetVersioned(ctx, "d")
	must(err)
	clock.Advance(2 * time.Second)
	// A plain Set over a lapsed row reclaims it with a fresh life: the
	// statement must test the old deadline before it clears it, which on
	// MySQL means assigning exp last.
	must(st.Set(ctx, "d", []byte("new")))
	if ok, _, err := cas.CompareAndSwap(ctx, "d", oldD.Version, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("a token from before the lapse matched the key Set after it: %v, %v", ok, err)
	}
	newD, _, err := vr.GetVersioned(ctx, "d")
	must(err)
	oldLife, _ := lifeVer(t, oldD.Version)
	if life, ver := lifeVer(t, newD.Version); life == oldLife || ver != 1 {
		t.Errorf("Set over a lapsed row kept its life (%v) or did not restart its counter (ver %d)", life == oldLife, ver)
	}
	must(st.Delete(ctx, "d"))

	if _, ok, err := st.Get(ctx, "a"); ok || err != nil {
		t.Errorf("Get of a lapsed key: found %v, %v", ok, err)
	}
	if ok, err := ex.Exists(ctx, "a"); ok || err != nil {
		t.Errorf("Exists of a lapsed key: %v, %v", ok, err)
	}
	if _, ok, err := vr.GetVersioned(ctx, "a"); ok || err != nil {
		t.Errorf("GetVersioned of a lapsed key: found %v, %v", ok, err)
	}
	if info, err := er.Expiration(ctx, "a"); err != nil || info.State != iqkvs.ExpirationMissing {
		t.Errorf("Expiration of a lapsed key: %v, %v", info.State, err)
	}
	var keys []string
	for k, err := range sc.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		must(err)
		keys = append(keys, k)
	}
	if len(keys) != 1 || keys[0] != "b" {
		t.Errorf("Keys after the lapse = %q, want only b", keys)
	}
	for e, err := range sc.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true, Direction: iqkvs.Reverse}) {
		must(err)
		if e.Key != "b" {
			t.Errorf("Scan yielded the lapsed key %q", e.Key)
		}
	}
	if n, err := sz.Len(ctx); n != 1 || err != nil {
		t.Errorf("Len after the lapse = %d, %v; want 1", n, err)
	}
	if n, err := sz.Bytes(ctx); n != int64(len("b")+len("vb")) || err != nil {
		t.Errorf("Bytes after the lapse = %d, %v; want %d", n, err, len("b")+len("vb"))
	}
	res, err := br.GetMany(ctx, []string{"a", "b"}, nil)
	must(err)
	if res[0].Found || !res[1].Found {
		t.Errorf("GetMany after the lapse: %+v", res)
	}
	if ok, err := cond.Replace(ctx, "a", []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("Replace of a lapsed key: %v, %v", ok, err)
	}
	if ok, err := to.Touch(ctx, "a", time.Hour); ok || err != nil {
		t.Errorf("Touch of a lapsed key: %v, %v", ok, err)
	}
	if ok, err := pe.Persist(ctx, "a"); ok || err != nil {
		t.Errorf("Persist of a lapsed key: %v, %v", ok, err)
	}
	if gt, ok := f.GetToucher(); ok {
		if v, found, err := gt.GetAndTouch(ctx, "a", time.Hour); found || v != nil || err != nil {
			t.Errorf("GetAndTouch of a lapsed key: %q, found %v, %v", v, found, err)
		}
	}
	if vcas, ok := f.ValueCompareAndSwapper(); ok {
		// The lapsed row still holds "old" in the table.
		if ok, err := vcas.CompareAndSwapValue(ctx, "a", []byte("old"), []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
			t.Errorf("CompareAndSwapValue of a lapsed key with its old value: %v, %v", ok, err)
		}
	}
	if v, ok := f.Viewer(); ok {
		called := false
		if found, err := v.View(ctx, "a", func([]byte) error { called = true; return nil }); found || called || err != nil {
			t.Errorf("View of a lapsed key: found %v, called %v, %v", found, called, err)
		}
	}
	if pc, ok := f.PrefixCounter(); ok {
		if n, err := pc.LenPrefix(ctx, ""); n != 1 || err != nil {
			t.Errorf("LenPrefix(\"\") after the lapse = %d, %v; want 1", n, err)
		}
		if n, err := pc.LenPrefix(ctx, "a"); n != 0 || err != nil {
			t.Errorf("LenPrefix(\"a\") of a lapsed key = %d, %v; want 0", n, err)
		}
	}
	if ok, err := cas.CompareAndDelete(ctx, "a", old.Version); ok || err != nil {
		t.Errorf("CompareAndDelete of a lapsed key with its old token: %v, %v", ok, err)
	}
	if ok, _, err := cas.CompareAndSwap(ctx, "a", old.Version, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("CompareAndSwap of a lapsed key with its old token: %v, %v", ok, err)
	}
	if n, err := ctr.Increment(ctx, "c", 1, 0); n != 1 || err != nil {
		t.Errorf("Increment of a lapsed counter = %d, %v; want it to start again at 1", n, err)
	}
	if ok, err := cond.Create(ctx, "a", []byte("new"), iqkvs.WriteOptions{}); !ok || err != nil {
		t.Fatalf("Create over a lapsed key: %v, %v", ok, err)
	}
	if ok, _, err := cas.CompareAndSwap(ctx, "a", old.Version, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("a token from before the lapse matched the key created after it: %v, %v", ok, err)
	}
	if ok, err := cond.Create(ctx, "a", []byte("again"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("Create over a live key: %v, %v", ok, err)
	}
	if v, _, _ := st.Get(ctx, "a"); string(v) != "new" {
		t.Errorf("after a refused Create the value is %q", v)
	}
	if _, _, err := cas.CompareAndSwap(ctx, "a", iqkvs.Version{Driver: "other", Token: []byte("x")}, nil, iqkvs.WriteOptions{}); !errors.Is(err, iqkvs.ErrInvalidVersion) {
		t.Errorf("a foreign token: %v, want ErrInvalidVersion", err)
	}
}

// item05ServerClock runs the expiry path production runs: no injected clock,
// so a networked engine judges every deadline by the server's own clock and
// SQLite by the system's. It waits for real time, a few hundred
// milliseconds.
func item05ServerClock(t *testing.T, s Subject) {
	st := s.Open(t, nil)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	ttlw, _ := f.TTLWriter()
	er, _ := f.ExpirationReader()
	cond, _ := f.ConditionalWriter()
	if ttlw == nil || er == nil || cond == nil {
		t.Fatal("the store does not offer the v1 common set")
	}
	const ttl = 300 * time.Millisecond
	before := time.Now()
	if err := ttlw.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
		t.Fatal(err)
	}
	info, err := er.Expiration(ctx, "k")
	if err != nil || info.State != iqkvs.ExpirationScheduled || info.Remaining <= 0 || info.Remaining > ttl+time.Millisecond {
		t.Fatalf("Expiration just after SetTTL(%v): %+v, %v", ttl, info, err)
	}
	if info.ExpiresAt.Before(before.Add(ttl - 50*time.Millisecond)) {
		t.Errorf("the deadline %v is earlier than %v after the write began at %v", info.ExpiresAt, ttl, before)
	}
	time.Sleep(time.Until(info.ExpiresAt) + 50*time.Millisecond)
	if _, ok, err := st.Get(ctx, "k"); ok || err != nil {
		t.Errorf("Get after the server's deadline: found %v, %v", ok, err)
	}
	if ok, err := cond.Create(ctx, "k", []byte("w"), iqkvs.WriteOptions{}); !ok || err != nil {
		t.Errorf("Create after the server's deadline: %v, %v", ok, err)
	}
}

// lifeVer reads the life and the write counter out of a version token,
// 0x01, the store's tag, life and ver, each eight bytes: white-box, because
// only the token shows whether a write reclaimed a row or carried it on.
func lifeVer(t *testing.T, v iqkvs.Version) (life, ver int64) {
	t.Helper()
	if len(v.Token) != 25 {
		t.Fatalf("a token of %d bytes", len(v.Token))
	}
	return int64(binary.BigEndian.Uint64(v.Token[9:17])), int64(binary.BigEndian.Uint64(v.Token[17:])) //nolint:gosec // G115: the bits
}
