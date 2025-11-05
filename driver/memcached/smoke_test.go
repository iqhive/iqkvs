package memcached

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TestEachProtocolRoundTrips is the first thing that has to work: every variant
// writes a value, reads it back and removes it.
//
// It is here rather than left to the conformance suite because a protocol that
// cannot do this fails every case of that suite at once, and a failure that says
// which of the three commands went wrong is worth more than four hundred that
// say the store is broken.
func TestEachProtocolRoundTrips(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			if _, found, err := store.Get(ctx, "absent"); err != nil || found {
				t.Fatalf("a key that was never written: found=%v err=%v", found, err)
			}
			if err := store.Set(ctx, "k", []byte("value")); err != nil {
				t.Fatalf("writing: %v", err)
			}
			value, found, err := store.Get(ctx, "k")
			if err != nil || !found || string(value) != "value" {
				t.Fatalf("reading back: value=%q found=%v err=%v", value, found, err)
			}
			if err := store.Delete(ctx, "k"); err != nil {
				t.Fatalf("deleting: %v", err)
			}
			if _, found, _ := store.Get(ctx, "k"); found {
				t.Fatal("the key is still there after a delete")
			}
		})
	}
}

// TestTheFourDescriptorsDifferByDesign pins what each protocol advertises.
//
// The four descriptors are not the same and the differences are the whole of
// criterion 35's answer, so they are asserted here rather than left to
// be read off a report: a protocol that quietly gained or lost a capability
// would change what a caller's type assertion finds.
func TestTheFourDescriptorsDifferByDesign(t *testing.T) {
	want := map[Protocol]struct {
		version bool
		exists  bool
	}{
		ProtocolAdapter: {version: false, exists: false},
		ProtocolText:    {version: false, exists: false},
		ProtocolBinary:  {version: true, exists: false},
		ProtocolMeta:    {version: true, exists: true},
	}

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			desc := store.Descriptor()
			expected := want[protocol]

			if got := desc.Capabilities.Has(iqkvs.CapVersion); got != expected.version {
				t.Errorf("version: descriptor says %v, want %v", got, expected.version)
			}
			if got := desc.Capabilities.Has(iqkvs.CapExists); got != expected.exists {
				t.Errorf("exists: descriptor says %v, want %v", got, expected.exists)
			}

			// The method set has to agree with the descriptor, which is what
			// makes a type assertion a reliable way to ask.
			_, hasCAS := store.(iqkvs.CompareAndSwapper)
			if hasCAS != expected.version {
				t.Errorf("the method set has CompareAndSwapper=%v and the descriptor says version=%v", hasCAS, expected.version)
			}
			_, hasExister := store.(iqkvs.Exister)
			if hasExister != expected.exists {
				t.Errorf("the method set has Exister=%v and the descriptor says exists=%v", hasExister, expected.exists)
			}
			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Errorf("the descriptor and the method set disagree: %v", err)
			}
		})
	}
}

// TestExpiryArrivesOnTheServer decides that an expiry this driver sends is one
// the server acts on, for every protocol.
func TestExpiryArrivesOnTheServer(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			if err := store.SetTTL(ctx, "k", []byte("v"), 30*time.Second); err != nil {
				t.Fatalf("writing with an expiry: %v", err)
			}
			if _, found, _ := store.Get(ctx, "k"); !found {
				t.Fatal("the key went before its expiry")
			}
			h.server.Advance(31 * time.Second)
			if _, found, err := store.Get(ctx, "k"); err != nil || found {
				t.Fatalf("after the expiry: found=%v err=%v", found, err)
			}
		})
	}
}

// TestAnExpiryPastTheBoundaryIsAbsolute is the test whose name says that the
// boundary is this repository's choice and not the protocol's.
//
// memcached reads an exptime as an absolute Unix time only above 2592000.
// driverutil.MemcachedExpiry switches at 2592000 rather than above it, and the
// stamp it then sends is a Unix timestamp, which is far enough above the
// boundary to be read as absolute anyway. The three cases are one second below
// the boundary, on it, and one second above, and what is checked is that the
// value is still there afterwards: an unconverted duration would be read as a
// time in 1970 and the item would be gone at once.
func TestAnExpiryOnTheThirtyDayBoundaryIsThisRepositorysChoiceNotTheProtocols(t *testing.T) {
	const day = 24 * time.Hour
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			for _, ttl := range []time.Duration{
				30*day - time.Second,
				30 * day,
				30*day + time.Second,
			} {
				t.Run(ttl.String(), func(t *testing.T) {
					h := newHarness(t, protocol)
					store := h.open(t)
					ctx := t.Context()

					if err := store.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
						t.Fatalf("writing with an expiry of %v: %v", ttl, err)
					}
					if _, found, err := store.Get(ctx, "k"); err != nil || !found {
						t.Fatalf("the value written with an expiry of %v is not there: found=%v err=%v", ttl, found, err)
					}
					// Past the expiry it must be gone, whichever form it was
					// sent in.
					h.server.Advance(ttl + 2*time.Second)
					if _, found, _ := store.Get(ctx, "k"); found {
						t.Errorf("the value written with an expiry of %v outlived it", ttl)
					}
				})
			}
		})
	}
}

// TestAnUnreachableServerFailsOpen decides that Open returns an error rather
// than a store that will fail later.
func TestAnUnreachableServerFailsOpen(t *testing.T) {
	server := newFakeServer(t)
	address := server.Addr()
	server.Close()

	store, err := Open(t.Context(), Config{
		Addrs:         []string{address},
		Timeout:       200 * time.Millisecond,
		HealthTimeout: 500 * time.Millisecond,
	})
	if err == nil {
		_ = store.Close()
		t.Fatal("opening against a server that is not there succeeded")
	}
	if store != nil {
		t.Error("Open returned a store and an error")
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("the failure is %T, which is not an *iqkvs.OpError", err)
	}
	if opErr.Operation != iqkvs.OpOpen {
		t.Errorf("the failure names operation %v", opErr.Operation)
	}
}
