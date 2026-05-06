package etcd

import (
	"errors"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
)

// expiryWait is how long a test waits past an expiry before deciding the key
// has gone.
//
// A lease is a whole number of seconds, this driver adds a margin of one more,
// and the cluster revokes expired leases on a timer of its own rather than at
// the instant they expire. Waiting less than this is a flake on a busy machine
// and waiting much more is minutes across a package.
const expiryWait = 5 * time.Second

// shortTTL is the smallest expiry worth asking for here.
//
// The cluster's minimum lease life is two seconds, which
// TestCompatibilityFactsAreWhatTheDesignSays reads off the running server,
// and this driver raises anything below it to that. So every shorter expiry is
// this same test under another name, and this one is already at the floor.
const shortTTL = time.Second

// TestExpiry decides what the conformance suite cannot.
//
// The suite asks its expiry questions with a minute-long expiry, and a store
// with no controllable clock skips them against the contract's own bound rather
// than waiting a minute nine times. A cluster's clock cannot be injected, so
// the questions are asked here instead, at expiries a test can afford, and the
// answers are the same answers.
func TestExpiry(t *testing.T) {
	t.Parallel()
	h := newHarness()

	t.Run("ValueExpires", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if err := store.SetTTL(ctx, "k", []byte("v"), shortTTL); err != nil {
			t.Fatalf("writing with an expiry: %v", err)
		}
		if _, found, err := store.Get(ctx, "k"); err != nil || !found {
			t.Fatalf("the key was gone before its expiry: found=%v err=%v", found, err)
		}
		time.Sleep(expiryWait)
		if _, found, err := store.Get(ctx, "k"); err != nil || found {
			t.Errorf("the key outlived its expiry: found=%v err=%v", found, err)
		}
	})

	t.Run("ExpiryNeverArrivesEarly", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		// The whole of criterion 41's correctness half, end to end: whatever the
		// strategy, the key is still there for as long as the caller asked.
		written := time.Now()
		if err := store.SetTTL(ctx, "k", []byte("v"), 3*time.Second); err != nil {
			t.Fatalf("writing with an expiry: %v", err)
		}
		for time.Since(written) < 3*time.Second {
			if _, found, err := store.Get(ctx, "k"); err != nil || !found {
				t.Fatalf("the key went %v after a three second expiry was asked for: found=%v err=%v",
					time.Since(written), found, err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	})

	t.Run("PersistentWriteClearsAnExpiry", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if err := store.SetTTL(ctx, "k", []byte("v"), shortTTL); err != nil {
			t.Fatalf("writing with an expiry: %v", err)
		}
		if err := store.Set(ctx, "k", []byte("w")); err != nil {
			t.Fatalf("writing without one: %v", err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatalf("reading the expiry: %v", err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("a persistent write left the key %v, want persistent", info.State)
		}
		time.Sleep(expiryWait)
		if _, found, _ := store.Get(ctx, "k"); !found {
			t.Error("a persistent write did not clear the expiry the key had")
		}
	})

	t.Run("PreserveTTLKeepsIt", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if err := store.SetTTL(ctx, "k", []byte("v"), 30*time.Second); err != nil {
			t.Fatalf("writing with an expiry: %v", err)
		}
		swapped, err := store.Replace(ctx, "k", []byte("w"), iqkvs.WriteOptions{PreserveTTL: true})
		if err != nil || !swapped {
			t.Fatalf("replacing while preserving the expiry: swapped=%v err=%v", swapped, err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatalf("reading the expiry: %v", err)
		}
		if info.State != iqkvs.ExpirationScheduled {
			t.Errorf("a preserving write left the key %v, want scheduled", info.State)
		}
	})

	t.Run("PreserveTTLOnAConditionalCreateWritesWithoutOne", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		// A zero version is the caller saying they expect the key not to exist,
		// so a compare-and-swap carrying one is a create and has no expiry to
		// preserve. Asking the cluster to keep an absent key's lease is a
		// request it refuses outright, which reached the caller as a failed
		// write where the contract says an ordinary one.
		created, _, err := store.CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"),
			iqkvs.WriteOptions{PreserveTTL: true})
		if err != nil || !created {
			t.Fatalf("a preserving compare-and-swap against an absent key: created=%v err=%v", created, err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("the key it created is %v, want persistent", info.State)
		}

		// And the same call against a key that is there keeps the expiry it
		// had, which is the half that was already right.
		if err := store.SetTTL(ctx, "e", []byte("v"), 30*time.Second); err != nil {
			t.Fatal(err)
		}
		read, found, err := store.GetVersioned(ctx, "e")
		if err != nil || !found {
			t.Fatalf("reading the version back: found=%v err=%v", found, err)
		}
		swapped, _, err := store.CompareAndSwap(ctx, "e", read.Version, []byte("w"),
			iqkvs.WriteOptions{PreserveTTL: true})
		if err != nil || !swapped {
			t.Fatalf("a preserving compare-and-swap against a key with an expiry: swapped=%v err=%v", swapped, err)
		}
		if info, err := store.Expiration(ctx, "e"); err != nil || info.State != iqkvs.ExpirationScheduled {
			t.Errorf("the expiry was not kept: %v err=%v", info.State, err)
		}
	})

	t.Run("PreserveTTLAgainstAnAbsentKeyWritesWithoutOne", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		// This is the compatibility notes fact the mapping refuses to assume: etcd
		// refuses an ignore-lease write against a key that does not exist, so
		// the driver makes the absent case the other branch of one
		// transaction. The check is that the caller sees an ordinary write
		// rather than the cluster's refusal.
		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		if err := store.SetWithOptions(ctx, "k", []byte("v"), iqkvs.WriteOptions{PreserveTTL: true}); err != nil {
			t.Fatalf("a preserving write against an absent key failed: %v", err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("the key is %v, want persistent", info.State)
		}
	})

	t.Run("TouchSetsANewExpiry", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		found, err := store.Touch(ctx, "k", 30*time.Second)
		if err != nil || !found {
			t.Fatalf("touching: found=%v err=%v", found, err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationScheduled || info.Remaining <= 0 {
			t.Errorf("after a touch the key is %v with %v left", info.State, info.Remaining)
		}
		if _, found, err := store.Get(ctx, "k"); err != nil || !found {
			t.Errorf("a touch lost the value: found=%v err=%v", found, err)
		}

		persisted, err := store.Persist(ctx, "k")
		if err != nil || !persisted {
			t.Fatalf("persisting: found=%v err=%v", persisted, err)
		}
		info, err = store.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("after persisting the key is %v, want persistent", info.State)
		}
	})

	t.Run("IncrementExpiryAppliesOnlyOnCreation", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if _, err := store.Increment(ctx, "n", 1, shortTTL); err != nil {
			t.Fatalf("creating a counter with an expiry: %v", err)
		}
		if _, err := store.Increment(ctx, "n", 1, time.Hour); err != nil {
			t.Fatalf("incrementing an existing counter: %v", err)
		}
		// The second call named an hour and the key was already there, so the
		// expiry it named must have been ignored and the key must go when the
		// first one said.
		time.Sleep(expiryWait)
		if _, found, _ := store.Get(ctx, "n"); found {
			t.Error("an increment against an existing key replaced the expiry it was created with")
		}
	})

	t.Run("ALeaseIsNeverShorterThanAsked", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		for _, ttl := range []time.Duration{time.Second, 1500 * time.Millisecond, 4 * time.Second, 7 * time.Second} {
			if err := store.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
				t.Fatalf("writing with %v: %v", ttl, err)
			}
			info, err := store.Expiration(ctx, "k")
			if err != nil {
				t.Fatal(err)
			}
			// The cluster's own answer about the lease it granted, not this
			// process's arithmetic about when the write happened.
			if info.Remaining < ttl {
				t.Errorf("an expiry of %v produced a lease with %v left, which is shorter than was asked for", ttl, info.Remaining)
			}
		}
	})
}

// TestExpiryZeroIsRefused decides the interface's rule that a zero expiry is a
// mistake rather than a request for none.
func TestExpiryZeroIsRefused(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	for name, err := range map[string]error{
		"SetTTL":      store.SetTTL(ctx, "k", []byte("v"), 0),
		"Touch":       firstError(store.Touch(ctx, "k", 0)),
		"GetAndTouch": secondError(store.GetAndTouch(ctx, "k", 0)),
	} {
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("%s with a zero expiry returned %v, want an invalid expiry", name, err)
		}
	}
}

// TestConditionalAndVersions decides the mapping's transactional half: a
// conditional write is a transaction on the key's version and a
// compare-and-swap is one on its modification revision.
func TestConditionalAndVersions(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	created, err := store.Create(ctx, "k", []byte("one"), iqkvs.WriteOptions{})
	if err != nil || !created {
		t.Fatalf("creating: created=%v err=%v", created, err)
	}
	again, err := store.Create(ctx, "k", []byte("two"), iqkvs.WriteOptions{})
	if err != nil || again {
		t.Fatalf("creating twice: created=%v err=%v", again, err)
	}

	vv, found, err := store.GetVersioned(ctx, "k")
	if err != nil || !found {
		t.Fatalf("reading with a version: found=%v err=%v", found, err)
	}
	revision, found, err := store.Revision(ctx, "k")
	if err != nil || !found {
		t.Fatalf("reading the numeric version: found=%v err=%v", found, err)
	}
	if got := versionOf(int64(revision)); !got.Equal(vv.Version) {
		t.Errorf("the numeric version and the opaque one disagree: %v against %v", got, vv.Version)
	}

	swapped, next, err := store.CompareAndSwap(ctx, "k", vv.Version, []byte("three"), iqkvs.WriteOptions{})
	if err != nil || !swapped {
		t.Fatalf("swapping on the version just read: swapped=%v err=%v", swapped, err)
	}
	if next.Equal(vv.Version) {
		t.Error("the version did not change across a write")
	}

	stale, _, err := store.CompareAndSwap(ctx, "k", vv.Version, []byte("four"), iqkvs.WriteOptions{})
	if err != nil || stale {
		t.Fatalf("swapping on a stale version: swapped=%v err=%v", stale, err)
	}

	deleted, err := store.CompareAndDelete(ctx, "k", vv.Version)
	if err != nil || deleted {
		t.Fatalf("deleting on a stale version: deleted=%v err=%v", deleted, err)
	}
	deleted, err = store.CompareAndDelete(ctx, "k", next)
	if err != nil || !deleted {
		t.Fatalf("deleting on the current version: deleted=%v err=%v", deleted, err)
	}

	// A version from another store's driver is refused rather than
	// misinterpreted.
	_, _, err = store.CompareAndSwap(ctx, "k", iqkvs.Version{Driver: "somebody-else", Token: []byte("xx")}, []byte("v"), iqkvs.WriteOptions{})
	if !errors.Is(err, iqkvs.ErrInvalidVersion) {
		t.Errorf("a foreign version returned %v, want an invalid version", err)
	}
}

// TestSwapReturnsThePreviousValue decides that Swap is one request rather than a
// read and a write with a window between them.
func TestSwapReturnsThePreviousValue(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	prev, found, err := store.Swap(ctx, "k", []byte("one"), iqkvs.WriteOptions{})
	if err != nil || found || prev != nil {
		t.Fatalf("swapping into an absent key: prev=%q found=%v err=%v", prev, found, err)
	}
	prev, found, err = store.Swap(ctx, "k", []byte("two"), iqkvs.WriteOptions{})
	if err != nil || !found || string(prev) != "one" {
		t.Fatalf("swapping: prev=%q found=%v err=%v", prev, found, err)
	}
}

// TestIncrementRefusesWhatIsNotACounter decides that a value in another
// encoding is an error rather than a silent reset.
func TestIncrementRefusesWhatIsNotACounter(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "n", []byte("not a number")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Increment(ctx, "n", 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("incrementing a value that is not a counter returned %v", err)
	}
	if err := store.Set(ctx, "n", []byte("9223372036854775807")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Increment(ctx, "n", 1, 0); !errors.Is(err, iqkvs.ErrOverflow) {
		t.Errorf("overflowing a counter returned %v", err)
	}
}

// TestClearScoping decides the rule the design does not make: a store
// whose scope is the cluster's whole keyspace may not clear it.
func TestClearScoping(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()

	t.Run("APrefixedStoreClearsItsOwnScope", func(t *testing.T) {
		store := h.open(t)
		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := store.Clear(ctx); err != nil {
			t.Fatalf("clearing a scope of its own: %v", err)
		}
		if n, err := store.Len(ctx); err != nil || n != 0 {
			t.Errorf("after a clear the store holds %d entries (err=%v)", n, err)
		}
		if !iqkvs.Inspect(store).Capabilities.Has(iqkvs.CapClear) {
			t.Error("a store that can clear does not advertise it")
		}
	})

	t.Run("AStoreWithNoPrefixRefuses", func(t *testing.T) {
		cfg := h.config()
		cfg.Prefix = ""
		store, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("opening: %v", err)
		}
		defer func() { _ = store.Close() }()

		if err := store.Clear(ctx); !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("clearing the cluster's whole keyspace returned %v, want unsupported", err)
		}
		if iqkvs.Inspect(store).Capabilities.Has(iqkvs.CapClear) {
			t.Error("a store that refuses to clear still advertises the capability")
		}
		if _, offered := iqkvs.FeaturesOf(store).Clearer(); offered {
			t.Error("a store that refuses to clear still offers the interface")
		}
		if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
			t.Errorf("the three views disagree: %v", err)
		}
	})

	t.Run("AllowFlushIsTheOptIn", func(t *testing.T) {
		cfg := h.config()
		prefix := cfg.Prefix
		cfg.Prefix = ""
		cfg.AllowFlush = true
		store, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("opening: %v", err)
		}
		defer func() { _ = store.Close() }()

		if err := store.Set(ctx, prefix+"only-this-one", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if !iqkvs.Inspect(store).Capabilities.Has(iqkvs.CapClear) {
			t.Error("the opt-in did not advertise the capability")
		}
		if _, offered := iqkvs.FeaturesOf(store).Clearer(); !offered {
			t.Error("the opt-in did not offer the interface")
		}
	})
}

// TestExistsTransfersNoValue decides that Exists is a count rather than a read
// whose value is discarded, which is the sort of claim a mapping document makes
// and nobody checks.
func TestExistsTransfersNoValue(t *testing.T) {
	t.Parallel()
	h := newHarness()
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("a value long enough to notice")); err != nil {
		t.Fatal(err)
	}
	// The check is on the request rather than on the answer: a count-only range
	// asks the cluster for no keys and no values, and the client's own view of
	// what it sent is the only place that is visible without a proxy.
	resp, err := store.Client().Get(ctx, store.native("k"), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) != 0 {
		t.Errorf("a count-only range returned %d entries", len(resp.Kvs))
	}
	if resp.Count != 1 {
		t.Errorf("a count-only range counted %d, want 1", resp.Count)
	}
	if found, err := store.Exists(ctx, "k"); err != nil || !found {
		t.Errorf("Exists said found=%v err=%v", found, err)
	}
}

// firstError returns the error of a (bool, error) pair, for a table of calls
// whose shapes differ.
func firstError(_ bool, err error) error { return err }

// secondError returns the error of a (value, bool, error) triple.
func secondError(_ []byte, _ bool, err error) error { return err }
