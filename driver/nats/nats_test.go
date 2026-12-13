package nats_test

import (
	"context"
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// The suite runs over encoded keys: its own keys include ones a subject cannot
// carry, such as "a:b", so a store with raw keys refuses them by design. The
// raw configuration's refusals are TestKeyRulesAreEnforcedBeforeAnyIO's.
//
// The bucket is the one that can expire a key, and TestConformanceWithoutExpiry
// runs the buckets that keep history.
func TestConformance(t *testing.T) {
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t) }, kvtest.WithContract(oneMessageContract(open(t))))
}

// oneMessageContract is the contract of a store over a bucket of one message
// per key, less the case that updates a key twice and resumes a watch from
// before. That bucket no longer has the first update, so what it owes the
// watch is a resynchronisation, which TestResumingPastTheRetainedHistory
// holds it to.
func oneMessageContract(s iqkvs.Store) kvtest.Contract {
	contract := kvtest.ContractOf(iqkvs.Inspect(s))
	contract.WatchRevisioned = false
	return contract
}

// realExpiriesVar opts in to the suite's expiry cases, which wait for real
// minute-long expiries because this store's clock is the server's.
const realExpiriesVar = "IQKVS_NATS_REAL_EXPIRIES"

func TestConformanceWithRealExpiries(t *testing.T) {
	if os.Getenv(realExpiriesVar) == "" {
		t.Skipf("set %s=1 to run the conformance suite's expiry cases, which wait for real minute-long expiries", realExpiriesVar)
	}
	contract := oneMessageContract(open(t))
	contract.MaxTTLWait = 70 * time.Second
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t) }, kvtest.WithContract(contract))
}

// The expiry cases at a second's scale, which is what runs in every build: a
// key given a second is gone within a few, touching one moves its expiry,
// persisting one removes it, and an increment keeps the expiry the counter
// was created with rather than refreshing it.
func TestExpiriesAtTheServer(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for real expiries")
	}
	s := open(t)
	ctx := t.Context()
	gone := func(key string) bool {
		t.Helper()
		deadline := time.Now().Add(6 * time.Second)
		for time.Now().Before(deadline) {
			switch _, found, err := s.Get(ctx, key); {
			case err != nil:
				t.Fatal(err)
			default:
				if !found {
					return true
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		return false
	}

	// Over a value with no expiry, which must not come back with the expiry
	// of the one that replaced it.
	if err := s.Set(ctx, "short", []byte("older")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetTTL(ctx, "short", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if info, err := s.Expiration(ctx, "short"); err != nil || info.State != iqkvs.ExpirationScheduled || info.Remaining > time.Second {
		t.Errorf("a one-second key reports %+v, %v", info, err)
	}
	if err := s.SetTTL(ctx, "persisted", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if found, err := s.Persist(ctx, "persisted"); err != nil || !found {
		t.Fatalf("Persist: %v, %v", found, err)
	}
	if _, err := s.Increment(ctx, "counter", 1, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment(ctx, "counter", 1, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.SetTTL(ctx, "touched", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if found, err := s.Touch(ctx, "touched", time.Hour); err != nil || !found {
		t.Fatalf("Touch: %v, %v", found, err)
	}

	if !gone("short") {
		t.Error("a key given a second was still there six seconds later")
	}
	if !gone("counter") {
		t.Error("a later increment refreshed the counter's expiry")
	}
	for _, key := range []string{"persisted", "touched"} {
		if _, found, err := s.Get(ctx, key); err != nil || !found {
			t.Errorf("%s expired: %v, %v", key, found, err)
		}
	}
	if info, err := s.Expiration(ctx, "persisted"); err != nil || info.State != iqkvs.ExpirationPersistent {
		t.Errorf("a persisted key reports %+v, %v", info, err)
	}
}

// A bucket that cannot expire a key is a configuration a deployment can have,
// and the store over it offers no expiry rather than one that would uncover
// an older value.
//
// Delete markers do not change that: the server places one only for a key's
// last remaining message.
func TestConformanceWithoutExpiry(t *testing.T) {
	for name, adjust := range map[string]func(*jetstream.KeyValueConfig){
		"HistoryWithoutMarkers": func(c *jetstream.KeyValueConfig) { c.History = 5; c.LimitMarkerTTL = 0 },
		"HistoryWithMarkers":    func(c *jetstream.KeyValueConfig) { c.History = 16 },
	} {
		t.Run(name, func(t *testing.T) {
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t, adjust) })
		})
	}
}

func TestConformanceNested(t *testing.T) {
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Prefix": func(s iqkvs.Store) iqkvs.Store {
			return namespace.Prefix(s, "nested", namespace.Options{Separator: "."})
		},
		"Emulate": func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixAndEmulate": func(s iqkvs.Store) iqkvs.Store {
			return emulate.Wrap(namespace.Prefix(s, "nested", namespace.Options{Separator: "."}))
		},
		"Faulty":  func(s iqkvs.Store) iqkvs.Store { return kvtest.NewFaulty(s, kvtest.FaultConfig{Seed: 1}) },
		"Timeout": func(s iqkvs.Store) iqkvs.Store { return iqkvs.WithTimeout(s, time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Run("Expiring", func(t *testing.T) {
				kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return wrap(open(t)) },
					kvtest.WithContract(oneMessageContract(wrap(open(t)))))
			})
			t.Run("KeepingHistory", func(t *testing.T) {
				kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
					return wrap(open(t, func(c *jetstream.KeyValueConfig) { c.History = 16 }))
				})
			})
		})
	}
}

// A key the bucket cannot hold is refused before anything is sent, which is
// the driver report's seventh item for a store with restricted keys: a closed
// connection proves nothing was attempted.
func TestKeyRulesAreEnforcedBeforeAnyIO(t *testing.T) {
	e := server_(t)
	cfg := e.config(e.bucket(t))
	cfg.KeyEncoding = nats.KeyEncodingRaw
	s, err := nats.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.Conn().Close()
	for _, key := range []string{"", "has space", "a..b", ".lead", "trail.", "wild*", "wild>", "bin\x00ary", "ü"} {
		if err := s.Set(t.Context(), key, []byte("v")); !errors.Is(err, iqkvs.ErrInvalidKey) {
			t.Errorf("Set(%q) returned %v, want ErrInvalidKey", key, err)
		}
		if _, _, err := s.Get(t.Context(), key); !errors.Is(err, iqkvs.ErrInvalidKey) {
			t.Errorf("Get(%q) returned %v, want ErrInvalidKey", key, err)
		}
	}
}

// Open creates nothing.
func TestOpenCreatesNothing(t *testing.T) {
	e := server_(t)
	if _, err := nats.Open(t.Context(), e.config("never_created")); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("opening a missing bucket returned %v, want ErrInvalidArgument", err)
	}
	if _, err := e.js.KeyValue(t.Context(), "never_created"); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Errorf("Open created the bucket: %v", err)
	}
}

// A lent connection is the caller's, and Close leaves it open.
func TestALentConnectionSurvivesClose(t *testing.T) {
	e := server_(t)
	cfg := nats.Config{Conn: e.conn, Bucket: e.bucket(t)}
	s, err := nats.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if e.conn.IsClosed() {
		t.Error("closing the store closed a connection it was lent")
	}
}

// The descriptor follows the bucket: per-key expiry only where an expired
// value cannot uncover the one before it.
func TestExpiryFollowsTheBucket(t *testing.T) {
	for name, tc := range map[string]struct {
		adjust func(*jetstream.KeyValueConfig)
		ttl    bool
	}{
		"history of one, no markers": {func(c *jetstream.KeyValueConfig) { c.History = 1; c.LimitMarkerTTL = 0 }, false},
		"markers":                    {func(c *jetstream.KeyValueConfig) { c.History = 1 }, true},
		"history without markers":    {func(c *jetstream.KeyValueConfig) { c.History = 3; c.LimitMarkerTTL = 0 }, false},
		"history with markers":       {func(c *jetstream.KeyValueConfig) { c.History = 3 }, false},
	} {
		t.Run(name, func(t *testing.T) {
			d := open(t, tc.adjust).Descriptor()
			if got := d.Capabilities.Has(iqkvs.CapTTL); got != tc.ttl {
				t.Errorf("CapTTL is %v, want %v", got, tc.ttl)
			}
		})
	}
}

// A resumption from a revision the bucket no longer holds says so.
func TestResumingPastTheRetainedHistory(t *testing.T) {
	s := open(t, func(c *jetstream.KeyValueConfig) { c.History = 1 })
	ctx := t.Context()
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	first, _, err := s.GetVersioned(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := s.Set(ctx, "a", []byte("again")); err != nil {
			t.Fatal(err)
		}
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for ev, err := range s.Watch(wctx, iqkvs.WatchOptions{FromVersion: first.Version}) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Type != iqkvs.EventResyncRequired || !ev.Compacted {
			t.Errorf("the first event of a resumption past the history is %v", ev.Type)
		}
		return
	}
}

func TestMappingDocumentMatchesTheStore(t *testing.T) {
	m := kvtest.CheckMapping(t, open(t), "MAPPING.md")
	if m.Tier != kvtest.Tier2 {
		t.Errorf("the document claims %v and this driver is Tier 2", m.Tier)
	}
}

func TestTheLongestExpiryIsKeptAndALongerOneIsRefused(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	longest := s.Descriptor().TTL.Max
	if longest <= 0 {
		t.Fatal("the store publishes no longest expiry")
	}
	if err := s.SetTTL(ctx, "longest", []byte("v"), longest); err != nil {
		t.Fatal(err)
	}
	// Past the point where a wrapped expiry would have removed it.
	time.Sleep(2 * time.Second)
	if _, found, err := s.Get(ctx, "longest"); err != nil || !found {
		t.Errorf("the key with the longest expiry: found %v, %v", found, err)
	}
	for _, ttl := range []time.Duration{longest + 1, 250 * 365 * 24 * time.Hour, math.MaxInt64} {
		if err := s.SetTTL(ctx, "longer", []byte("v"), ttl); !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("SetTTL with %v: %v, want ErrInvalidTTL", ttl, err)
		}
	}
}
