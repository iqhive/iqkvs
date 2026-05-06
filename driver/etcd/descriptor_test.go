package etcd

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// driverutilNativeClientOf is the toolkit's own lookup, named here so that the
// test reads as the check it is.
func driverutilNativeClientOf(store any) (any, bool) { return driverutil.NativeClientOf(store) }

// TestDescriptorIsHonestAboutTheBackend checks each declared field against what
// the running cluster actually does, rather than against the constant this
// driver wrote.
//
// That distinction is the whole of the driver report item 6. A test that read the
// descriptor and asserted the descriptor would pass for a driver that claimed
// anything at all.
func TestDescriptorIsHonestAboutTheBackend(t *testing.T) {
	t.Parallel()
	h := newHarness()
	store := h.open(t)
	ctx := t.Context()
	d := iqkvs.Inspect(store)

	t.Run("Ordering", func(t *testing.T) {
		if d.Ordering != iqkvs.Bytewise {
			t.Fatalf("the descriptor declares %v", d.Ordering)
		}
		st := h.open(t)
		// Keys chosen so that a byte comparison and any plausible locale
		// comparison disagree.
		keys := []string{"B", "a", "\xff", "\x01", "Z"}
		for _, key := range keys {
			if err := st.Set(ctx, key, []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		got := collectKeys(t, st, iqkvs.ScanOptions{Unbounded: true})
		want := slices.Clone(keys)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("the enumeration returned %q, which is not bytewise order", got)
		}
	})

	t.Run("Atomicity", func(t *testing.T) {
		if d.Atomicity != iqkvs.MultiKey {
			t.Fatalf("the descriptor declares %v", d.Atomicity)
		}
		st := h.open(t)
		// Keys with nothing in common, which is what MultiKey claims and
		// MultiKeyScoped does not: no partition, no slot, no shared placement.
		items := []iqkvs.SetItem{
			{Key: "\x00first", Value: []byte("1")},
			{Key: "zzzzzzzzzzzzzzzz", Value: []byte("2")},
			{Key: "somewhere/else/entirely", Value: []byte("3")},
		}
		if err := st.AtomicSetMany(ctx, items); err != nil {
			t.Fatalf("an indivisible batch across unrelated keys failed: %v", err)
		}
		for _, item := range items {
			if _, found, _ := st.Get(ctx, item.Key); !found {
				t.Errorf("%q was not written", item.Key)
			}
		}
	})

	t.Run("Consistency", func(t *testing.T) {
		if d.Consistency != iqkvs.Linearizable {
			t.Fatalf("the descriptor declares %v", d.Consistency)
		}
		// A write made through one store is visible to the next read made
		// through another, with no coordination between them. That is what a
		// linearizable read buys and what an eventual one does not promise.
		writer := h.open(t)
		reader := h.openAt(t, writer.Prefix())
		for i := range 50 {
			key := fmt.Sprintf("k%02d", i)
			if err := writer.Set(ctx, key, []byte("v")); err != nil {
				t.Fatal(err)
			}
			if _, found, err := reader.Get(ctx, key); err != nil || !found {
				t.Fatalf("a linearizable read did not see a write that had already returned: found=%v err=%v", found, err)
			}
		}
	})

	t.Run("SerializableReadsAreDeclaredWeaker", func(t *testing.T) {
		st := h.open(t, WithSerializableReads())
		if got := iqkvs.Inspect(st).Consistency; got != iqkvs.Eventual {
			t.Errorf("a store with serialisable reads declares %v, want eventual", got)
		}
		// And a caller who cannot have that is refused rather than told in a
		// note nothing branches on.
		err := iqkvs.Require(st, iqkvs.Requirements{MinConsistency: iqkvs.Linearizable})
		if !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
			t.Errorf("a strict consistency requirement was met by a serialisable store: %v", err)
		}
	})

	t.Run("Expiration", func(t *testing.T) {
		st0 := h.open(t)
		if d.Expiration != iqkvs.NativeCoarse {
			t.Fatalf("the descriptor declares %v", d.Expiration)
		}
		// The bound on how much longer than they asked a caller's key may
		// live, which is the second a lease is granted in plus the margin every
		// expiry is raised by. Checked as the arithmetic rather than as a
		// constant, so that a change to either term has to be published.
		if want := LeaseResolution + (Config{}).leaseMargin(); d.TTL.Resolution != want {
			t.Fatalf("the descriptor declares a resolution of %v, want %v", d.TTL.Resolution, want)
		}
		// And the longest expiry the driver will accept, which it knows and
		// which a zero here would publish as no maximum at all.
		if want := MaxLeaseLife - (Config{}).leaseMargin(); d.TTL.Max != want {
			t.Errorf("the descriptor declares a maximum expiry of %v, want %v", d.TTL.Max, want)
		}
		if err := st0.SetTTL(ctx, "at-the-maximum", []byte("v"), d.TTL.Max); err != nil {
			t.Errorf("an expiry of exactly the published maximum was refused: %v", err)
		}
		if err := st0.SetTTL(ctx, "beyond", []byte("v"), d.TTL.Max+time.Second); !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("an expiry beyond the published maximum returned %v, want an invalid expiry", err)
		}
		// Coarse rather than exact: the cluster keeps the expiry itself, and it
		// keeps it to a whole second.
		st := st0
		if err := st.SetTTL(ctx, "k", []byte("v"), 1500*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		info, err := st.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.Precision != time.Second {
			t.Errorf("the expiry is reported to a precision of %v", info.Precision)
		}
		if info.Remaining%time.Second != 0 {
			t.Errorf("the cluster reported a remaining life of %v, which is not a whole number of seconds", info.Remaining)
		}
	})

	t.Run("Retention", func(t *testing.T) {
		if d.Retention != iqkvs.NoEviction {
			t.Fatalf("the descriptor declares %v", d.Retention)
		}
		// Nothing here can prove a cluster never evicts. What it can do is
		// show that this one does not discard a key under a load that a cache
		// would, which is the strongest thing a test can say about it.
		st := h.open(t)
		const keys = 500
		items := make([]iqkvs.SetItem, keys)
		for i := range items {
			items[i] = iqkvs.SetItem{Key: fmt.Sprintf("k%04d", i), Value: make([]byte, 1024)}
		}
		if err := st.SetMany(ctx, items); err != nil {
			t.Fatal(err)
		}
		if n, err := st.Len(ctx); err != nil || n != keys {
			t.Errorf("after writing %d keys the store holds %d (err=%v)", keys, n, err)
		}
	})

	t.Run("KeyRules", func(t *testing.T) {
		if d.Capabilities.Has(iqkvs.CapEmptyKey) {
			t.Error("the descriptor claims the empty key, which etcd refuses")
		}
		if !d.Capabilities.Has(iqkvs.CapBinaryKey) {
			t.Fatal("the descriptor does not claim binary keys")
		}
		st := h.open(t)
		key := string([]byte{0x00, 0x01, 0xff, 0xfe, '\n', '"'})
		if err := st.Set(ctx, key, []byte("v")); err != nil {
			t.Fatalf("a key of arbitrary bytes was refused: %v", err)
		}
		if _, found, err := st.Get(ctx, key); err != nil || !found {
			t.Errorf("a key of arbitrary bytes did not read back: found=%v err=%v", found, err)
		}
		if err := st.Set(ctx, "", []byte("v")); !errors.Is(err, iqkvs.ErrInvalidKey) {
			t.Errorf("the empty key returned %v, want an invalid key", err)
		}
	})

	t.Run("VersionsAreStoreWideAndNeverReused", func(t *testing.T) {
		st := h.open(t)
		seen := map[uint64]struct{}{}
		for i := range 20 {
			key := fmt.Sprintf("k%02d", i%3)
			if err := st.Set(ctx, key, []byte("v")); err != nil {
				t.Fatal(err)
			}
			revision, found, err := st.Revision(ctx, key)
			if err != nil || !found {
				t.Fatal(err)
			}
			if _, repeated := seen[revision]; repeated {
				t.Fatalf("revision %d was issued twice", revision)
			}
			seen[revision] = struct{}{}
		}
	})

	t.Run("EveryAdvertisedCapabilityHasALevel", func(t *testing.T) {
		for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
			if !d.Capabilities.Has(bit) {
				continue
			}
			level, ok := d.Support[bit]
			if !ok {
				t.Errorf("%v is advertised with no support level", bit)
			}
			if level == iqkvs.Unsupported {
				t.Errorf("%v is advertised and its level says unsupported", bit)
			}
		}
	})
}

// TestDurabilityFollowsTheMemberCount decides the probe's one judgement: a
// cluster of one member writes to one disk, and calling that replicated would
// be a claim nobody checked.
func TestDurabilityFollowsTheMemberCount(t *testing.T) {
	t.Parallel()

	single := newHarness().open(t)
	if got := iqkvs.Inspect(single).Durability; got != iqkvs.Fsynced {
		t.Errorf("a store against one member declares %v, want fsynced", got)
	}

	members := startCluster(t, 3)
	cluster := newClusterHarness(members).open(t)
	if got := iqkvs.Inspect(cluster).Durability; got != iqkvs.Replicated {
		t.Errorf("a store against three members declares %v, want replicated", got)
	}
}

// TestProbedAndConfigDependent decides what section 4 says about a capability
// nobody verified.
func TestProbedAndConfigDependent(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()

	t.Run("AProbedStoreSaysSo", func(t *testing.T) {
		store := h.open(t,
			WithServerLimits(DefaultMaxTxnOps, DefaultMaxRequestBytes),
			WithMinLeaseTTL(DefaultMinLeaseTTL))
		d := iqkvs.Inspect(store)
		if !d.Probed {
			t.Error("a store whose probe answered does not report it")
		}
		if d.Limits.ConfigDependent {
			t.Error("a store whose three unreadable facts were all stated still marks its limits as unverified")
		}
		if err := iqkvs.Require(store, iqkvs.Requirements{
			Capabilities: iqkvs.CapAtomicBatch,
			Strict:       true,
		}); err != nil {
			t.Errorf("a strict requirement over stated limits was refused: %v", err)
		}
	})

	// The three facts are the cluster's --max-txn-ops, its --max-request-bytes
	// and its minimum lease life, and each is stated or guessed on its own. A
	// store that stated the two sizes and took the default expiry floor still
	// publishes a TTL.Min nobody read, and the case below is the one that used
	// to pass while the flag said the descriptor had been verified.
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"NothingStated", nil},
		{"OnlyTheSizes", []Option{WithServerLimits(DefaultMaxTxnOps, DefaultMaxRequestBytes)}},
		{"OnlyTheMinimumLeaseLife", []Option{WithMinLeaseTTL(DefaultMinLeaseTTL)}},
		{"OnlyTheTransactionLimit", []Option{func(c *Config) { c.MaxTxnOps = DefaultMaxTxnOps }}},
	} {
		t.Run("AStoreThatGuessedAnyOfThemMarksThem/"+tc.name, func(t *testing.T) {
			store := h.open(t, tc.opts...)
			d := iqkvs.Inspect(store)
			if !d.Limits.ConfigDependent {
				t.Error("a store that took a default for a fact the client API cannot read does not mark its limits as depending on a configuration nobody read")
			}
			err := iqkvs.Require(store, iqkvs.Requirements{
				Capabilities: iqkvs.CapAtomicBatch,
				Strict:       true,
			})
			if !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
				t.Errorf("a strict requirement over guessed limits returned %v, want a refusal", err)
			}
		})
	}

	t.Run("AStoreThatDidNotProbeLeavesCapabilitiesUnknown", func(t *testing.T) {
		store, err := Open(ctx, h.config(WithProbe(false)))
		if err != nil {
			t.Fatalf("opening: %v", err)
		}
		defer func() { _ = store.Close() }()

		d := iqkvs.Inspect(store)
		if d.Probed {
			t.Error("a store that did not probe reports that it did")
		}
		if got := d.SupportFor(iqkvs.CapPersistent); got != iqkvs.Unknown {
			t.Errorf("a capability the probe would have decided is %v, want unknown", got)
		}
		if !d.Limits.ConfigDependent {
			t.Error("a store that did not probe does not mark its limits")
		}
		err = iqkvs.Require(store, iqkvs.Requirements{
			Capabilities: iqkvs.CapPersistent,
			Strict:       true,
		})
		if !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
			t.Errorf("a strict requirement for an unverified capability returned %v, want a refusal", err)
		}
		// And the same requirement without Strict is met, which is the
		// difference the flag exists for.
		if err := iqkvs.Require(store, iqkvs.Requirements{Capabilities: iqkvs.CapPersistent}); err != nil {
			t.Errorf("a requirement that is not strict was refused: %v", err)
		}
	})
}

// TestDescriptorIsConstantAcrossPing decides section 4's other rule: a
// descriptor taken before Ping and after it compares equal field by field, and
// what a re-probe learns arrives through the report instead.
func TestDescriptorIsConstantAcrossPing(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	before := iqkvs.Inspect(store)
	if err := store.Ping(ctx); err != nil {
		t.Fatalf("pinging: %v", err)
	}
	after := iqkvs.Inspect(store)
	if !reflect.DeepEqual(before, after) {
		t.Errorf("the descriptor changed across Ping:\n%+v\n%+v", before, after)
	}

	report := store.Reprobe(ctx)
	if !report.Ran {
		t.Error("a re-probe over a client this driver owns did not run")
	}
	if again := iqkvs.Inspect(store); !reflect.DeepEqual(before, again) {
		t.Error("the descriptor changed across Reprobe")
	}
}

// TestEscapeHatchIsDeclared decides that the hatch section 6 requires is
// reachable by the interface a check asserts rather than only by a method name.
func TestEscapeHatchIsDeclared(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)

	if store.Client() == nil || store.Unwrap() == nil {
		t.Fatal("the escape hatch returns nothing")
	}
	if store.Client() != store.Unwrap() {
		t.Error("the two spellings of the escape hatch return different clients")
	}
	native, ok := driverutilNativeClientOf(store)
	if !ok || native == nil {
		t.Fatal("the escape hatch is not reachable through the declared interface")
	}
	if native != store.Client() {
		t.Error("the declared interface returns a different client from the named methods")
	}
}
