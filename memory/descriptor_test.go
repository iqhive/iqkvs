package memory

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// This file is an internal test because one of the properties it protects
// cannot be reached from outside the package. The image format's bound is
// applied only to a store that advertises [iqkvs.CapImage], and every store
// this package builds advertises it, so the other branch of [maxItemBytes] is
// exercised by calling the function rather than by configuring a store that
// does not exist yet.

// limitedStore is the part of a store these tests exercise: the description it
// publishes about how large an item it takes, and every entry point that has to
// agree with that description.
//
// It is written out rather than assembled from the portable interfaces because
// the point of the list is that it is a list. The defect these tests were
// written for lived in one of these entry points and not in the others, and a
// test that reached them through an interface nobody maintains would grow a
// hole the moment a new one was added.
type limitedStore interface {
	Descriptor() iqkvs.Descriptor
	Close() error

	Set(ctx context.Context, key string, value []byte) error
	SetString(ctx context.Context, key, value string) error
	StoreString(key, value string) error
	SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error)
	Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error)
	Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error)
	CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error)
	CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error)
	SetMany(ctx context.Context, items []iqkvs.SetItem) error
	AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error
	SaveImage(ctx context.Context, w io.Writer) error
}

// constructors returns one store from each of the package's four public
// constructors, built from cfg.
//
// All four are built for every property here because the descriptor is where
// the previous round's worst finding lived: a claim that held for the engine
// somebody happened to test and for no other. The two cache constructors reach
// the same fields through [cache.cacheDescriptor], which amends the shared
// descriptor rather than replacing it, and that amendment is exactly the kind
// of thing that quietly drops a field.
func constructors(t *testing.T, cfg Config) []struct {
	name  string
	store limitedStore
} {
	t.Helper()
	out := []struct {
		name  string
		store limitedStore
	}{
		{"read-mostly", NewReadMostly(cfg)},
		{"balanced", NewBalanced(cfg)},
		{"read-mostly cache", NewReadMostlyCache(cfg)},
		{"balanced cache", NewBalancedCache(cfg)},
	}
	for _, c := range out {
		t.Cleanup(func() { _ = c.store.Close() })
	}
	return out
}

// A store that advertises the image capability must publish the largest item it
// can actually save, because a caller reads a zero limit as no limit and plans
// against it.
//
// The defect: a default store reported CapImage with Limits.MaxKeyBytes and
// Limits.MaxValueBytes both zero, accepted a value of sixteen megabytes, and
// then refused to save an image of itself. The store took what it could not
// keep, and the caller found out at SaveImage with the value already stored.
//
// The default configuration is used deliberately. The defect reproduces on the
// defaults, so a test that configured a limit to make the assertion hold would
// be testing the one case that was never broken.
func TestADefaultStorePublishesTheLargestItemItCanSave(t *testing.T) {
	for _, c := range constructors(t, Config{}) {
		t.Run(c.name, func(t *testing.T) {
			d := c.store.Descriptor()
			if d.Capabilities&iqkvs.CapImage == 0 {
				t.Fatal("this store does not offer imaging, so the limit below is not the one to check")
			}
			if d.Limits.MaxValueBytes != MaxImageItemBytes {
				t.Errorf("Limits.MaxValueBytes = %d, want %d; zero reads as no limit and this store has one",
					d.Limits.MaxValueBytes, MaxImageItemBytes)
			}
			if d.Limits.MaxKeyBytes != MaxImageItemBytes {
				t.Errorf("Limits.MaxKeyBytes = %d, want %d; zero reads as no limit and this store has one",
					d.Limits.MaxKeyBytes, MaxImageItemBytes)
			}
		})
	}
}

// Every engine kind publishes the same item limit, because the limit belongs to
// the image format and the front end that writes it rather than to any table.
//
// This is the sweep the previous round's descriptor finding did not have. An
// unconditional claim about atomicity survived three reviews because nobody
// asked it of more than one engine, and a limit is exactly the same shape of
// claim.
func TestEveryEngineKindPublishesTheSameItemLimit(t *testing.T) {
	for _, kind := range EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			cfg := Config{Engine: kind}
			if cfg.Validate(EngineStriped) != nil {
				// Only the evicting table needs more than the defaults, and it
				// needs a policy and a bound. The bound is far larger than this
				// test writes, so what is exercised is the descriptor rather
				// than the policy.
				cfg.MaxEntries = 1 << 20
				cfg.Eviction = EvictionPolicies()[0]
			}
			ran := false
			if cfg.Validate(EngineCOW) == nil {
				ran = true
				assertItemLimit(t, "read-mostly", NewReadMostly(cfg).Descriptor(), MaxImageItemBytes)
			}
			if cfg.Validate(EngineStriped) == nil {
				ran = true
				assertItemLimit(t, "balanced", NewBalanced(cfg).Descriptor(), MaxImageItemBytes)
			}
			if !ran {
				t.Fatalf("kind %s can serve neither role, so it is registered and unreachable", kind)
			}
		})
	}
}

func assertItemLimit(t *testing.T, role string, d iqkvs.Descriptor, want int) {
	t.Helper()
	if d.Limits.MaxKeyBytes != want {
		t.Errorf("%s: Limits.MaxKeyBytes = %d, want %d", role, d.Limits.MaxKeyBytes, want)
	}
	if d.Limits.MaxValueBytes != want {
		t.Errorf("%s: Limits.MaxValueBytes = %d, want %d", role, d.Limits.MaxValueBytes, want)
	}
}

// The published limit is what the caller configured, and the format's bound
// when they configured nothing, because either one alone is a limit that is not
// true.
//
// Publishing the format's limit alone would be the mirror image of the original
// defect: a caller who asked for values of at most sixty-four bytes would be
// told they could send sixteen megabytes, and the write would refuse them.
//
// There is no row here for a configured limit above the format's bound. That
// used to be published narrowed to the bound, and it is now refused by
// [Config.Validate] instead, which
// TestALimitLargerThanTheStoreCanKeepIsRefused in config_test.go covers: a
// configuration that never reaches a constructor cannot have a published limit.
func TestThePublishedLimitIsWhatTheCallerAskedFor(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured int
		want       int
	}{
		{"unset", 0, MaxImageItemBytes},
		{"one byte", 1, 1},
		{"well under the format's bound", 64, 64},
		{"one byte under the format's bound", MaxImageItemBytes - 1, MaxImageItemBytes - 1},
		{"exactly the format's bound", MaxImageItemBytes, MaxImageItemBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{MaxKeyBytes: tc.configured, MaxValueBytes: tc.configured}
			for _, c := range constructors(t, cfg) {
				assertItemLimit(t, c.name, c.store.Descriptor(), tc.want)
			}
		})
	}
}

// A store that does not advertise imaging is not bound by the image format's
// limit, and must publish and enforce only what its caller configured.
//
// No configuration in this package produces such a store today, because
// SaveImage and LoadImage are methods on the shared front end rather than on
// one engine, so the coupling is exercised here by calling the function with
// the capability cleared. Without this the conditional is untested and the next
// person to read it cannot tell whether it means anything.
func TestAStoreWithoutTheImageCapabilityKeepsOnlyItsConfiguredLimit(t *testing.T) {
	unimageable := storeCapabilities() &^ iqkvs.CapImage
	for _, configured := range []int{0, 64, MaxImageItemBytes, MaxImageItemBytes + 1, 1 << 30} {
		if got := maxItemBytes(configured, unimageable); got != configured {
			t.Errorf("maxItemBytes(%d, without CapImage) = %d, want %d; "+
				"the image format's bound was applied to a store that cannot be imaged",
				configured, got, configured)
		}
	}
	// The same input with the capability present is the other half of the
	// claim, so that a function which ignored its capabilities entirely would
	// not pass the loop above.
	if got := maxItemBytes(0, storeCapabilities()); got != MaxImageItemBytes {
		t.Errorf("maxItemBytes(0, with CapImage) = %d, want %d", got, MaxImageItemBytes)
	}
}

// Image bounds belong to the capabilities supplied by the constructor. A
// package-wide constant would reject configurations for representations that
// cannot persist images. The supplied capability set must decide the refusal.
func TestTheImageBoundIsAskedOfTheCapabilitiesGivenAndNotOfThisPackage(t *testing.T) {
	unimageable := storeCapabilities() &^ iqkvs.CapImage
	for _, field := range []struct {
		name string
		set  func(int) Config
	}{
		{"MaxKeyBytes", func(n int) Config { return Config{MaxKeyBytes: n} }},
		{"MaxValueBytes", func(n int) Config { return Config{MaxValueBytes: n} }},
	} {
		t.Run(field.name, func(t *testing.T) {
			// Every length from the first the image format cannot name up to
			// the largest int there is, because the defect was a branch that
			// never looked at the length at all and a single length would not
			// say which of the two inputs decided.
			for _, n := range []int{MaxImageItemBytes + 1, 1 << 30, math.MaxInt} {
				if err := checkItemBytes(field.set(n), unimageable); err != nil {
					t.Errorf("checkItemBytes(%s=%d, capabilities without CapImage) = %v; "+
						"a store that cannot be written out as an image is not bound by "+
						"what an image can name, and this refusal reads the package's "+
						"constant rather than the capabilities it was given",
						field.name, n, err)
				}
				if err := checkItemBytes(field.set(n), unimageable|iqkvs.CapImage); err == nil {
					t.Errorf("checkItemBytes(%s=%d, capabilities with CapImage) = nil; "+
						"a store that can be written out as an image cannot keep an item "+
						"the format has no length for", field.name, n)
				}
			}
		})
	}
}

// The refusal and the published limit are one question asked in two places, so
// a configuration the refusal accepts is one the descriptor publishes unchanged
// and a configuration it refuses is one the descriptor would have had to
// narrow.
//
// This is what stops the two drifting apart. A bound enforced in one and not
// the other is how the store came to take a value at sixteen megabytes it could
// not save, and the two are written as one expression here precisely so that
// somebody editing one of them cannot leave the other behind.
func TestTheRefusalAcceptsExactlyWhatTheDescriptorCanPublishUnchanged(t *testing.T) {
	for _, caps := range []struct {
		name string
		caps iqkvs.Capability
	}{
		{"with CapImage", storeCapabilities()},
		{"without CapImage", storeCapabilities() &^ iqkvs.CapImage},
	} {
		t.Run(caps.name, func(t *testing.T) {
			for _, n := range []int{
				1, 64, MaxImageItemBytes - 1, MaxImageItemBytes,
				MaxImageItemBytes + 1, 1 << 30, math.MaxInt,
			} {
				// Zero is left out on purpose. It means the caller configured
				// no limit of their own, so publishing the format's bound
				// against it is the store filling a blank rather than
				// overriding a number somebody chose.
				narrowed := maxItemBytes(n, caps.caps) != n
				refused := checkItemBytes(Config{MaxValueBytes: n}, caps.caps) != nil
				if narrowed != refused {
					t.Errorf("at MaxValueBytes=%d the descriptor would publish %d "+
						"and the refusal returned refused=%v; a limit that is narrowed "+
						"and not refused is a field the caller set and the store never honoured",
						n, maxItemBytes(n, caps.caps), refused)
				}
				// The same length in the key field, because the defect this
				// package keeps finding is a rule applied to one of a pair.
				if got := checkItemBytes(Config{MaxKeyBytes: n}, caps.caps) != nil; got != refused {
					t.Errorf("at %d the key field was refused=%v and the value field refused=%v; "+
						"the format bounds both by the same twenty-four bits", n, got, refused)
				}
			}
		})
	}
}

// oversized is one byte more than any store here can save, which is what makes
// it the interesting length. It is built once and shared, because it is sixteen
// megabytes and every entry point below is handed the same one.
func oversized() (string, []byte) {
	s := strings.Repeat("x", MaxImageItemBytes+1)
	return s, []byte(s)
}

// Every write entry point refuses an item the store cannot save, and refuses it
// with the error the package already uses for that.
//
// The defect was that none of them did. It is enumerated across every entry
// point rather than tested on SetString alone because a refusal that reaches
// one door and not the one beside it is the failure this round exists to stop:
// a batch and an atomic batch validate through a different function from the
// single-key path, and that function had its own copy of the test.
func TestEveryWriteEntryPointRefusesAnItemTheStoreCannotSave(t *testing.T) {
	ctx := context.Background()
	big, bigBytes := oversized()

	// Two shapes rather than four: an unbounded store and an evicting one. The
	// entry points are methods on the front end both share, so what changes
	// between the four constructors is the descriptor, which
	// TestADefaultStorePublishesTheLargestItemItCanSave covers on all four.
	for _, c := range []struct {
		name  string
		store limitedStore
	}{
		{"read-mostly", NewReadMostly(Config{})},
		{"balanced cache", NewBalancedCache(Config{})},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Cleanup(func() { _ = c.store.Close() })
			s := c.store

			for _, e := range []struct {
				name string
				call func(key string, value []byte, valueStr string) error
			}{
				{"Set", func(k string, v []byte, _ string) error { return s.Set(ctx, k, v) }},
				{"SetString", func(k string, _ []byte, v string) error { return s.SetString(ctx, k, v) }},
				{"StoreString", func(k string, _ []byte, v string) error { return s.StoreString(k, v) }},
				{"SetTTL", func(k string, v []byte, _ string) error { return s.SetTTL(ctx, k, v, time.Minute) }},
				{"Create", func(k string, v []byte, _ string) error {
					_, err := s.Create(ctx, k, v, iqkvs.WriteOptions{})
					return err
				}},
				{"Replace", func(k string, v []byte, _ string) error {
					_, err := s.Replace(ctx, k, v, iqkvs.WriteOptions{})
					return err
				}},
				{"Swap", func(k string, v []byte, _ string) error {
					_, _, err := s.Swap(ctx, k, v, iqkvs.WriteOptions{})
					return err
				}},
				{"CompareAndSwap", func(k string, v []byte, _ string) error {
					_, _, err := s.CompareAndSwap(ctx, k, iqkvs.Version{}, v, iqkvs.WriteOptions{})
					return err
				}},
				{"CompareAndSwapValue", func(k string, v []byte, _ string) error {
					_, err := s.CompareAndSwapValue(ctx, k, nil, v, iqkvs.WriteOptions{})
					return err
				}},
				{"SetMany", func(k string, v []byte, _ string) error {
					return s.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: v}})
				}},
				{"AtomicSetMany", func(k string, v []byte, _ string) error {
					return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: k, Value: v}})
				}},
			} {
				t.Run(e.name+"/value", func(t *testing.T) {
					assertRefused(t, e.call("k", bigBytes, big), iqkvs.ErrValueTooLarge)
				})
				t.Run(e.name+"/key", func(t *testing.T) {
					assertRefused(t, e.call(big, []byte("v"), "v"), iqkvs.ErrKeyTooLarge)
				})
			}

			// Nothing was stored, so the store can still save an image of
			// itself. This is the property the whole finding is about, and
			// checking the errors alone would not have caught a refusal that
			// wrote the entry first.
			if err := s.SaveImage(ctx, io.Discard); err != nil {
				t.Errorf("SaveImage: %v; a refused write left something behind", err)
			}
		})
	}
}

func assertRefused(t *testing.T, err, want error) {
	t.Helper()
	if err == nil {
		t.Fatalf("the write was accepted; the store took what it cannot save")
	}
	if !errors.Is(err, want) {
		t.Errorf("error is %v, want one wrapping %v", err, want)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("error is %T, want an *iqkvs.OpError naming the operation", err)
	}
	if opErr.Kind != iqkvs.KindInvalid {
		t.Errorf("Kind = %v, want %v; an item the store will never take is a bad argument rather than a shortage",
			opErr.Kind, iqkvs.KindInvalid)
	}
}

// A queued write is refused too, and the refusal reaches the caller at Flush.
//
// The queue is a second way into the same entry points, and the previous round
// closed a guard on one of two callers of the same reservation. This is the
// other caller here: [Writer] acknowledges before it applies, so an oversized
// value queued behind it would otherwise be reported as accepted and then
// silently dropped.
func TestAQueuedWriteIsRefusedAtFlush(t *testing.T) {
	ctx := context.Background()
	big, _ := oversized()

	s := NewReadMostly(Config{Writer: WriterConfig{QueueDepth: 4}})
	t.Cleanup(func() { _ = s.Close() })
	w := s.Writer()

	if err := w.SetString(ctx, "k", big); err != nil {
		// A queue may also refuse at the enqueue, which is just as good.
		assertRefused(t, err, iqkvs.ErrValueTooLarge)
		return
	}
	assertRefused(t, w.Flush(ctx), iqkvs.ErrValueTooLarge)
}

// An item of exactly the published limit is kept whole, handed back whole, and
// survives being saved and loaded again, which is what makes the limit the
// largest length that works rather than the first that does not.
//
// The defect this half exists for was a sentence rather than a branch. Both
// [maxItemBytes] and SaveImage said a store could not keep an item of
// [MaxImageItemBytes] "or more" while the checks beside them refused only more
// than that, so the documented bound and the enforced bound differed by a byte
// and the documented one was the tighter. Somebody reconciling the two by
// moving the code to the sentence would lose a byte the format can carry, and
// would do it to items already stored, which is why the round trip is here and
// not only the write: a store that took the write and then could not give the
// value back at full length, or could not load back what it saved, would be
// failing at the bound in the place a caller would find it last.
func TestAnItemOfExactlyTheLimitSurvivesWholeAndCanBeSaved(t *testing.T) {
	ctx := context.Background()

	// The default configuration, because the bound under test is the image
	// format's and the defaults are where it applies with nothing else in the
	// way. A configured limit is a different property, and
	// TestAConfiguredLimitIsStillEnforced has it.
	roundTrip := func(t *testing.T, s *ReadMostly, key, value string) {
		t.Helper()
		var img bytes.Buffer
		if err := s.SaveImage(ctx, &img); err != nil {
			t.Fatalf("SaveImage: %v; the store published a limit it cannot save at", err)
		}
		back := NewReadMostly(Config{})
		t.Cleanup(func() { _ = back.Close() })
		if err := back.LoadImage(ctx, bytes.NewReader(img.Bytes())); err != nil {
			t.Fatalf("LoadImage: %v; the store saved an image it cannot read", err)
		}
		got, ok, err := back.Get(ctx, key)
		if err != nil || !ok {
			t.Fatalf("Get after the round trip: found=%v err=%v", ok, err)
		}
		if string(got) != value {
			t.Errorf("the value came back %d bytes long, and %d went in",
				len(got), len(value))
		}
	}

	t.Run("value", func(t *testing.T) {
		s := NewReadMostly(Config{})
		t.Cleanup(func() { _ = s.Close() })
		limit := s.Descriptor().Limits.MaxValueBytes
		// Without this the test would pass on a store that published no limit
		// at all, by writing a value of zero bytes and saving it, which is the
		// state the defect was in.
		if limit <= 0 {
			t.Fatalf("Limits.MaxValueBytes = %d, so there is no published limit to write up to", limit)
		}
		value := strings.Repeat("x", limit)
		if err := s.SetString(ctx, "k", value); err != nil {
			t.Fatalf("a value of exactly the published %d bytes was refused: %v", limit, err)
		}
		got, ok, err := s.Get(ctx, "k")
		if err != nil || !ok {
			t.Fatalf("Get of the value just written: found=%v err=%v", ok, err)
		}
		if len(got) != limit {
			t.Errorf("Get returned %d bytes for a value of exactly the published %d",
				len(got), limit)
		}
		roundTrip(t, s, "k", value)
		// The byte above the bound is refused, so that a store which had
		// stopped enforcing the limit entirely would fail here rather than pass
		// everything above.
		assertRefused(t, s.SetString(ctx, "k", strings.Repeat("x", limit+1)), iqkvs.ErrValueTooLarge)
	})

	t.Run("key", func(t *testing.T) {
		s := NewReadMostly(Config{})
		t.Cleanup(func() { _ = s.Close() })
		limit := s.Descriptor().Limits.MaxKeyBytes
		if limit <= 0 {
			t.Fatalf("Limits.MaxKeyBytes = %d, so there is no published limit to write up to", limit)
		}
		key := strings.Repeat("k", limit)
		if err := s.SetString(ctx, key, "v"); err != nil {
			t.Fatalf("a key of exactly the published %d bytes was refused: %v", limit, err)
		}
		if _, ok, err := s.Get(ctx, key); err != nil || !ok {
			t.Fatalf("Get of the key just written: found=%v err=%v", ok, err)
		}
		roundTrip(t, s, key, "v")
		assertRefused(t, s.SetString(ctx, strings.Repeat("k", limit+1), "v"), iqkvs.ErrKeyTooLarge)
	})
}

// A configured limit below the format's bound is still the one enforced, on
// every entry point, so that tightening the limit does not quietly stop working
// because a second bound was introduced above it.
func TestAConfiguredLimitIsStillEnforced(t *testing.T) {
	ctx := context.Background()
	const limit = 8
	for _, c := range constructors(t, Config{MaxKeyBytes: limit, MaxValueBytes: limit}) {
		t.Run(c.name, func(t *testing.T) {
			s := c.store
			if err := s.SetString(ctx, "k", strings.Repeat("v", limit)); err != nil {
				t.Fatalf("a value of exactly the configured %d bytes was refused: %v", limit, err)
			}
			assertRefused(t, s.SetString(ctx, "k", strings.Repeat("v", limit+1)), iqkvs.ErrValueTooLarge)
			assertRefused(t, s.SetMany(ctx, []iqkvs.SetItem{
				{Key: "k", Value: []byte(strings.Repeat("v", limit+1))},
			}), iqkvs.ErrValueTooLarge)
			assertRefused(t, s.AtomicSetMany(ctx, []iqkvs.SetItem{
				{Key: strings.Repeat("k", limit+1), Value: []byte("v")},
			}), iqkvs.ErrKeyTooLarge)
		})
	}
}

// The image builder still refuses an item no reference can name, and still says
// which key and what the limit is.
//
// This lives here, in the package's internal test, rather than beside the other
// image tests, because there is no longer any way to reach it from outside. The
// write path refuses such an item on every entry point, so no store can be made
// to hold one, and the check inside SaveImage is a backstop against an
// invariant breaking somewhere else. A backstop nobody exercises is a backstop
// that stops working quietly, and the message is the whole value of this one:
// an oversized value in a store of millions of entries is otherwise something
// its owner has to go and find.
func TestTheImageBuilderRefusesAnItemNoReferenceCanName(t *testing.T) {
	for _, tc := range []struct {
		name     string
		entry    imageEntry
		sentinel error
	}{
		{
			name:     "one byte of value too many",
			entry:    imageEntry{key: "the-key", rec: engine.Record{Val: strings.Repeat("v", MaxImageItemBytes+1)}},
			sentinel: iqkvs.ErrValueTooLarge,
		},
		{
			name:     "one byte of key too many",
			entry:    imageEntry{key: strings.Repeat("k", MaxImageItemBytes+1), rec: engine.Record{Val: "v"}},
			sentinel: iqkvs.ErrKeyTooLarge,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildImagePayload([]imageEntry{tc.entry})
			if err == nil {
				t.Fatal("a payload was built for an item no reference can name")
			}
			if !errors.Is(err, tc.sentinel) {
				t.Errorf("the refusal was %v, which is not %v", err, tc.sentinel)
			}
			// The key, so that the owner of a store of millions of entries does
			// not have to go and find which one it was. It is shortened when it
			// is the key that is oversized, so the message stays readable.
			if head := tc.entry.key[:min(len(tc.entry.key), 32)]; !strings.Contains(err.Error(), head) {
				t.Errorf("the refusal does not name the key it was about: %v", err)
			}
			if !strings.Contains(err.Error(), strconv.Itoa(MaxImageItemBytes)) {
				t.Errorf("the refusal does not say what the limit is: %v", err)
			}
		})
	}
}

// A refusal explains itself with the reason that goes with the bound it quotes,
// rather than with a reason written out by hand next to a number taken from
// somewhere else.
//
// The two travel together in [itemBound] because they are one fact about a
// store, and because the failure otherwise is silent. [checkItemBytes] takes
// its number generically, from whatever the capabilities bound an item to, and
// used to name the image format in the sentence it emitted. The moment a second
// capability bounds an item more tightly, that refusal would quote the new
// number and go on explaining the image, which is a check asking one question
// and reporting the answer to another: the defect this round was opened to fix,
// one level down.
//
// This cannot be tested by publishing a second bounding capability, because
// there is not one yet and inventing one here would be testing the test. What
// can be held is that the reason a caller is given is the reason the predicate
// holds, that the number is the number the descriptor publishes, and that a
// capability set which bounds nothing produces neither.
func TestTheReasonInARefusalComesFromWhateverBoundsTheStore(t *testing.T) {
	bound, why := itemBound(storeCapabilities())
	if bound == 0 || why == "" {
		t.Fatalf("this store bounds an item at %d for the reason %q; a bound without a reason "+
			"leaves a refusal with nothing to say, and a reason without a bound has nothing to refuse",
			bound, why)
	}
	// The same number the descriptor and the write path use, so that the
	// sentence and the enforcement cannot come apart.
	if got := maxItemBytes(0, storeCapabilities()); got != bound {
		t.Errorf("the refusal is written against %d and the descriptor publishes %d", bound, got)
	}

	for _, field := range []struct {
		name string
		cfg  Config
	}{
		{"MaxKeyBytes", Config{MaxKeyBytes: bound + 1}},
		{"MaxValueBytes", Config{MaxValueBytes: bound + 1}},
	} {
		err := checkItemBytes(field.cfg, storeCapabilities())
		if err == nil {
			t.Fatalf("%s above the bound was accepted", field.name)
		}
		if !strings.Contains(err.Error(), why) {
			t.Errorf("the refusal of %s explains itself in words of its own rather than in the reason "+
				"that comes with the bound:\n\tsaid:   %v\n\treason: %s", field.name, err, why)
		}
		if !strings.Contains(err.Error(), strconv.Itoa(bound)) {
			t.Errorf("the refusal of %s does not say what this store can keep: %v", field.name, err)
		}
	}

	// Nothing bounds an item here, so there is no number to quote and no reason
	// to give, and the predicate has nothing to refuse at any length.
	if bound, why := itemBound(0); bound != 0 || why != "" {
		t.Errorf("capabilities that bound nothing produced a bound of %d for the reason %q", bound, why)
	}
	if err := checkItemBytes(Config{MaxKeyBytes: math.MaxInt, MaxValueBytes: math.MaxInt}, 0); err != nil {
		t.Errorf("a store nothing bounds refused a limit anyway: %v", err)
	}
}

// A descriptor is a report about a store, and a report its holder can edit is
// not one.
//
// The two fields of an [iqkvs.Descriptor] that are not values are the notes and
// the support map, and this store builds both on every call, so a caller who
// writes to their own copy writes to their own copy and nothing else. This is
// here because the generic front end did not: it kept a description built at
// construction and handed out its slice header, so one caller changed what the
// store told every later one for the rest of its life. The same shape is one
// cached descriptor away here, and this is what would notice. See
// TestADescriptorIsAReportItsHolderCannotWriteBackTo in memory/generic.
//
// The strategy is named because it is what gives this descriptor a note to
// write to, and tampering with an empty slice would prove nothing. Everything
// else is the default.
func TestADescriptorIsAReportItsHolderCannotWriteBackTo(t *testing.T) {
	s := NewBalanced(Config{Expiration: ExpirationConfig{Sweeper: "lazy"}})
	defer closeStore(t, s)

	d := s.Descriptor()
	if len(d.Notes) == 0 {
		t.Fatal("the store has nothing to say, so writing to its notes proves nothing")
	}
	was := d.Notes[0]
	d.Notes[0] = "what a caller put there"
	if got := s.Descriptor().Notes[0]; got != was {
		t.Errorf("a caller who wrote to their own notes changed what the store reports: it now "+
			"says %q", got)
	}

	if len(d.Support) == 0 {
		t.Fatal("the store claims no capability, so writing to its support map proves nothing")
	}
	for bit, level := range d.Support {
		d.Support[bit] = iqkvs.Unknown
		if got := s.Descriptor().Support[bit]; got != level {
			t.Errorf("a caller who wrote to their own support map changed what the store reports "+
				"for %v: it is now %v", bit, got)
		}
		break
	}
}
