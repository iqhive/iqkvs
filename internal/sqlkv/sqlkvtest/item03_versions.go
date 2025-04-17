package sqlkvtest

import (
	"bytes"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// item03Versions holds every write to moving the version, which is what lets
// an UPDATE's changed-rows count stand for its matched-rows count on MySQL:
// a write of the value already stored still changes ver, so it reports one
// row. It also holds CompareAndSwap's returned token to the stored one and a
// key written again after a delete to a token its old one does not match.
func item03Versions(t *testing.T, s Subject) {
	st, _ := s.open(t)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	vr, _ := f.VersionedReader()
	cas, _ := f.CompareAndSwapper()
	cond, _ := f.ConditionalWriter()
	to, _ := f.Toucher()
	pe, _ := f.Persister()
	if vr == nil || cas == nil || cond == nil || to == nil || pe == nil {
		t.Fatal("the store does not offer the v1 common set")
	}
	token := func() iqkvs.Version {
		t.Helper()
		v, ok, err := vr.GetVersioned(ctx, "k")
		if err != nil || !ok {
			t.Fatalf("GetVersioned: %v %v", ok, err)
		}
		return v.Version
	}
	if err := st.Set(ctx, "k", []byte("same")); err != nil {
		t.Fatal(err)
	}
	prev := token()
	moved := func(what string, ok bool, err error) {
		t.Helper()
		if !ok || err != nil {
			t.Fatalf("%s of a live key with nothing to change reported %v, %v; want true", what, ok, err)
		}
		next := token()
		if bytes.Equal(next.Token, prev.Token) {
			t.Errorf("%s did not move the version", what)
		}
		prev = next
	}
	if err := st.Set(ctx, "k", []byte("same")); err != nil {
		t.Fatal(err)
	}
	moved("Set", true, nil)
	ok, err := cond.Replace(ctx, "k", []byte("same"), iqkvs.WriteOptions{PreserveTTL: true})
	moved("Replace", ok, err)
	ok, err = pe.Persist(ctx, "k")
	moved("Persist", ok, err)
	ok, err = to.Touch(ctx, "k", time.Hour)
	moved("Touch", ok, err)
	ok, err = to.Touch(ctx, "k", time.Hour)
	moved("a second Touch", ok, err)
	ok, next, err := cas.CompareAndSwap(ctx, "k", prev, []byte("same"), iqkvs.WriteOptions{PreserveTTL: true})
	stale := prev
	moved("CompareAndSwap", ok, err)
	if !bytes.Equal(next.Token, prev.Token) {
		t.Errorf("CompareAndSwap returned a token the stored row does not carry")
	}
	if ok, _, err := cas.CompareAndSwap(ctx, "k", stale, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("CompareAndSwap with a stale token: %v, %v", ok, err)
	}
	if ok, err := cas.CompareAndDelete(ctx, "k", stale); ok || err != nil {
		t.Errorf("CompareAndDelete with a stale token: %v, %v", ok, err)
	}
	if err := st.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := st.Set(ctx, "k", []byte("same")); err != nil {
		t.Fatal(err)
	}
	if ok, _, err := cas.CompareAndSwap(ctx, "k", prev, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("a token from before a delete matched the key written after it: %v, %v", ok, err)
	}
	if ok, err := cas.CompareAndDelete(ctx, "k", token()); !ok || err != nil {
		t.Errorf("CompareAndDelete with the current token: %v, %v", ok, err)
	}
}
