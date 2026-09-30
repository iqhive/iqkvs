package firestore

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// time37 is a fixed time with microseconds, for tokens.
func time37() time.Time { return time.Date(2026, 10, 4, 12, 0, 0, 37_000, time.UTC) }

func storeOver(collection string, enc KeyEncoding) *Store {
	return &Store{storeTag: storeTagFor(collection, enc)}
}

// A token decodes to what it was made from, for the key it was made for; for
// another key of the same store it matches nothing; from another store it is
// invalid; and the zero version expects absence.
func TestVersionTokens(t *testing.T) {
	const coll = "projects/p/databases/(default)/documents/kv"
	s := storeOver(coll, KeyEncodingSortedBase64)
	update, expiry := timestamp(time37()), time37().Add(time.Hour)
	v := s.versionOf("k", update, expiry)
	if len(v.Token) != tokenBytes || v.Driver != driverName {
		t.Fatalf("a token is %d bytes of driver %q", len(v.Token), v.Driver)
	}
	want, gotUpdate, gotExpiry, err := s.readVersion(iqkvs.OpCompareAndSwap, "k", v)
	if err != nil || want != expectAt || micros(gotUpdate) != micros(update) || !gotExpiry.Equal(expiry) {
		t.Errorf("a token read back as %v, %v, %v, %v", want, gotUpdate, gotExpiry, err)
	}
	if want, _, _, err := s.readVersion(iqkvs.OpCompareAndSwap, "other", v); err != nil || want != expectNothing {
		t.Errorf("a token of another key read as %v, %v; want it to match nothing", want, err)
	}
	if want, _, _, err := s.readVersion(iqkvs.OpCompareAndSwap, "k", iqkvs.Version{}); err != nil || want != expectAbsent {
		t.Errorf("the zero version read as %v, %v; want expect-absent", want, err)
	}
	persistent := s.versionOf("k", update, time.Time{})
	if _, _, e, err := s.readVersion(iqkvs.OpCompareAndSwap, "k", persistent); err != nil || !e.IsZero() {
		t.Errorf("a persistent key's token read back with expiry %v, %v", e, err)
	}
	for name, other := range map[string]*Store{
		"collection": storeOver(coll+"2", KeyEncodingSortedBase64),
		"encoding":   storeOver(coll, KeyEncodingHex),
		"database":   storeOver("projects/p/databases/other/documents/kv", KeyEncodingSortedBase64),
	} {
		if _, _, _, err := other.readVersion(iqkvs.OpCompareAndSwap, "k", v); !errors.Is(err, iqkvs.ErrInvalidVersion) {
			t.Errorf("a token from a store over another %s returned %v, want ErrInvalidVersion", name, err)
		}
	}
	for name, bad := range map[string]iqkvs.Version{
		"driver": {Driver: "dynamodb", Token: v.Token},
		"length": {Driver: driverName, Token: v.Token[:31]},
		"empty":  {Driver: driverName},
	} {
		if _, _, _, err := s.readVersion(iqkvs.OpCompareAndSwap, "k", bad); !errors.Is(err, iqkvs.ErrInvalidVersion) {
			t.Errorf("a token of the wrong %s returned %v, want ErrInvalidVersion", name, err)
		}
	}
	// Two documents one commit wrote share an update time, and their tokens
	// still differ.
	if s.versionOf("m1", update, time.Time{}).Equal(s.versionOf("m2", update, time.Time{})) {
		t.Error("two keys written at one update time have one version")
	}
}
