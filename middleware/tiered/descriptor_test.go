package tiered_test

import (
	"context"
	"errors"
	"iter"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// TestTheDescriptorIsNotAnIntersection is the sentence this shape has its own
// checkpoint for, and the one a future reader will otherwise get wrong.
//
// Retention is L2's and not the weaker of the two. A tier over an evicting L1
// and a non-evicting L2 loses nothing, because an L1 entry going away is a
// cache miss and a refill; an intersection would set MayEvict on the
// disagreement, and MayEvict is exactly what Require with NoEviction fails on.
// Worse, kvtest.ContractOf turns MayEvict into the licence that a value which
// disappeared without being deleted is not necessarily a defect, which is the
// one defect a read-through tier must not have, so the intersection would also
// excuse the failure this store's tests exist to catch.
func TestTheDescriptorIsNotAnIntersection(t *testing.T) {
	l1 := kvtest.NewFake(kvtest.FakeOptions{
		Retention:  iqkvs.MayEvict,
		Durability: iqkvs.Volatile,
	})
	l2 := kvtest.NewFake(kvtest.FakeOptions{
		Retention:  iqkvs.NoEviction,
		Durability: iqkvs.Replicated,
	})
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	// The value the mistake would produce, computed here so that the test
	// fails for the right reason if the members ever stop showing it.
	floor := iqkvs.IntersectDescriptors(iqkvs.Inspect(l1), iqkvs.Inspect(l2))
	if floor.Retention != iqkvs.MayEvict {
		t.Fatalf("the intersection reports retention %v, so this case cannot show the difference",
			floor.Retention)
	}

	got := store.Descriptor()
	if got.Retention != iqkvs.NoEviction {
		t.Errorf("the tier reports retention %v, and L2 does not evict", got.Retention)
	}
	if got.Durability != iqkvs.Replicated {
		t.Errorf("the tier reports durability %v, and L2 promises %v", got.Durability, iqkvs.Replicated)
	}

	// And the whole point of the field: a caller who needs a store that does
	// not discard data is accepted by this one.
	if err := iqkvs.Require(store, iqkvs.Requirements{NoEviction: true}); err != nil {
		t.Errorf("a caller requiring no eviction was refused by a tier whose L2 does not evict: %v", err)
	}
}

// TestWriteBackPublishesTheWeakerTiersRetentionAndDurability is the exception,
// and it is the reason the design keeps write-back off by default.
//
// Until it is flushed an acknowledged write has reached L1 and not L2, and
// after the flush its lasting copy is L2's, because L1's is a cache entry whose
// loss costs a refill. So the store keeps a write no better than whichever tier
// promises less, and may genuinely lose one it acknowledged. The descriptor
// says so rather than the documentation saying it, and the same Require that
// accepted the store above refuses it here.
//
// Both directions, because the rule was once L1's alone: over an L1 that
// promised more than L2 it published L1's promise, and the write-back tier
// passed a Require that write-through over the same two tiers failed.
func TestWriteBackPublishesTheWeakerTiersRetentionAndDurability(t *testing.T) {
	cases := []struct {
		name   string
		l1, l2 kvtest.FakeOptions
	}{
		{
			name: "L1WeakerThanL2",
			l1:   kvtest.FakeOptions{Retention: iqkvs.MayEvict, Durability: iqkvs.Volatile},
			l2:   kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated},
		},
		{
			name: "L2WeakerThanL1",
			l1:   kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated},
			l2:   kvtest.FakeOptions{Retention: iqkvs.MayEvict, Durability: iqkvs.Volatile},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := tiered.Wrap(kvtest.NewFake(c.l1), kvtest.NewFake(c.l2), tiered.WithWriteBack(8))
			defer closeStore(t, store)

			got := store.Descriptor()
			if got.Retention != iqkvs.MayEvict {
				t.Errorf("a write-back tier reports retention %v, and one of its tiers evicts", got.Retention)
			}
			if got.Durability != iqkvs.Volatile {
				t.Errorf("a write-back tier reports durability %v, and one of its tiers is %v",
					got.Durability, iqkvs.Volatile)
			}
			if err := iqkvs.Require(store, iqkvs.Requirements{NoEviction: true}); !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
				t.Errorf("a caller requiring no eviction was accepted by a write-back tier: %v", err)
			}
			if err := iqkvs.Require(store, iqkvs.Requirements{MinDurability: iqkvs.Fsynced}); err == nil {
				t.Error("a caller requiring durability was accepted by a tier that may lose an acknowledged write")
			}

			notes := strings.Join(got.Notes, "\n")
			if !strings.Contains(notes, "lose a write it acknowledged") {
				t.Errorf("the notes do not say what write-back costs:\n%s", notes)
			}
		})
	}
}

// TestWriteBackRetentionIsTheWeakerOfTheTwoWhicheverTierItIs is the rule
// itself, over every pair of retentions a tier can publish and in both orders.
//
// It is not the intersection's rule, which sets MayEvict on any disagreement:
// a tier that promised nothing does not become one that may evict, and a
// promise not to evict survives only where both tiers make it.
func TestWriteBackRetentionIsTheWeakerOfTheTwoWhicheverTierItIs(t *testing.T) {
	const (
		unknown    = iqkvs.RetentionUnknown
		keeps      = iqkvs.NoEviction
		evicts     = iqkvs.MayEvict
		configured = iqkvs.RetentionBackendConfigured
	)
	cases := []struct{ a, b, want iqkvs.Retention }{
		// Two tiers that agree leave the pair saying what both say. For two
		// backend-configured tiers, Redis over Redis for instance, no other
		// rule gives that: without it the pair says nothing, and
		// kvtest.ContractOf no longer grants the MayEvict licence it gives a
		// backend-configured store.
		{unknown, unknown, unknown},
		{keeps, keeps, keeps},
		{evicts, evicts, evicts},
		{configured, configured, configured},
		{keeps, evicts, evicts},
		{keeps, configured, configured},
		{keeps, unknown, unknown},
		{evicts, configured, evicts},
		{evicts, unknown, evicts},
		{configured, unknown, unknown},
	}
	// A tier that publishes a retention, and one with no descriptor at all
	// for the tier that publishes none.
	tier := func(r iqkvs.Retention) iqkvs.Store {
		if r == unknown {
			return newPlainStore()
		}
		return kvtest.NewFake(kvtest.FakeOptions{Retention: r})
	}
	for _, c := range cases {
		pairs := [][2]iqkvs.Retention{{c.a, c.b}}
		if c.a != c.b {
			pairs = append(pairs, [2]iqkvs.Retention{c.b, c.a})
		}
		for _, pair := range pairs {
			store := tiered.Wrap(tier(pair[0]), tier(pair[1]), tiered.WithWriteBack(8))
			if got := store.Descriptor().Retention; got != c.want {
				t.Errorf("a write-back tier over an L1 that is %v and an L2 that is %v publishes %v, want %v",
					pair[0], pair[1], got, c.want)
			}
			closeStore(t, store)
		}
	}
}

// TestConsistencyIsNeverBetterThanEventual, whatever the tiers are.
//
// None of the four invalidation mechanisms is both exact and synchronous, so a
// read served by L1 may precede L2's last write by however long the mechanism
// takes. Never claiming global linearizability is a rule about this field and
// not a sentence for a page.
func TestConsistencyIsNeverBetterThanEventual(t *testing.T) {
	store := tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{Consistency: iqkvs.Linearizable}),
		kvtest.NewFake(kvtest.FakeOptions{Consistency: iqkvs.Linearizable}),
		tiered.WithWatchInvalidation(),
	)
	defer closeStore(t, store)

	if got := store.Descriptor().Consistency; got != iqkvs.Eventual {
		t.Errorf("a tier over two linearizable stores publishes consistency %v", got)
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{MinConsistency: iqkvs.Sequential}); err == nil {
		t.Error("a caller requiring better than eventual consistency was accepted")
	}
}

// TestCountingAndSizingAreDroppedRatherThanSummed.
//
// A key present in both tiers is one key and a sum counts it twice, which is
// the argument the namespace wrapper already makes about a prefix over a shared
// backend.
func TestCountingAndSizingAreDroppedRatherThanSummed(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store := tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}))
	defer closeStore(t, store)

	caps := store.Descriptor().Capabilities
	for _, c := range []iqkvs.Capability{
		iqkvs.CapLen, iqkvs.CapExactLen, iqkvs.CapBytes, iqkvs.CapExactBytes, iqkvs.CapPrefixLen,
		iqkvs.CapImage,
	} {
		if caps.Has(c) {
			t.Errorf("the tier still advertises %v", c)
		}
	}
	for name, err := range map[string]error{
		"Len":       errOf2(store.Len(ctx)),
		"Bytes":     errOf2(store.Bytes(ctx)),
		"LenPrefix": errOf2(store.LenPrefix(ctx, "p")),
		"SaveImage": store.SaveImage(ctx, nil),
		"LoadImage": store.LoadImage(ctx, nil),
	} {
		var opErr *iqkvs.OpError
		switch {
		case err == nil:
			t.Errorf("%s did not refuse", name)
		case !errors.As(err, &opErr):
			t.Errorf("%s refused with %v, which carries no classification", name, err)
		case opErr.Kind != iqkvs.KindUnsupported || opErr.Retry != iqkvs.RetryNever:
			t.Errorf("%s refused as %v/%v", name, opErr.Kind, opErr.Retry)
		}
	}
}

// TestWriteBackDropsEveryOperationThatDependsOnWhatL2Holds.
//
// A write lives in L1 until it is flushed, so an increment applied to L2 would
// miss the pending writes and a compare-and-swap would compare against a value
// the tier has already superseded. Watching goes with them, and for a reason an
// enumeration's trick does not rescue: a scan can flush before it starts, and a
// subscription cannot, because the writes it is supposed to report are the ones
// made after it began.
func TestWriteBackDropsEveryOperationThatDependsOnWhatL2Holds(t *testing.T) {
	strictCaps := tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{}),
		kvtest.NewFake(kvtest.FakeOptions{}),
	)
	defer closeStore(t, strictCaps)
	back := tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{}),
		kvtest.NewFake(kvtest.FakeOptions{}),
		tiered.WithWriteBack(8),
	)
	defer closeStore(t, back)

	for _, c := range []iqkvs.Capability{
		iqkvs.CapCounter, iqkvs.CapConditional, iqkvs.CapVersion, iqkvs.CapValueCAS,
		iqkvs.CapSwap, iqkvs.CapTxn, iqkvs.CapAtomicBatch,
		iqkvs.CapWatch, iqkvs.CapWatchValues, iqkvs.CapWatchPrev,
	} {
		if !strictCaps.Descriptor().Capabilities.Has(c) {
			t.Fatalf("the default policy does not have %v, so this case cannot show that write-back drops it", c)
		}
		if back.Descriptor().Capabilities.Has(c) {
			t.Errorf("a write-back tier still advertises %v", c)
		}
	}

	// And the notes say so, rather than that those operations run on L2,
	// which is what they said: it is true of the other two policies only.
	notes := strings.Join(back.Descriptor().Notes, "\n")
	if strings.Contains(notes, "runs on L2 with the L1 entry invalidated") {
		t.Errorf("a write-back tier's notes say the operations it drops run on L2:\n%s", notes)
	}
	if !strings.Contains(notes, "every operation whose result depends on what L2 currently holds is dropped") {
		t.Errorf("a write-back tier's notes do not say what it drops:\n%s", notes)
	}
}

// TestOverAnL1ThatCannotRemoveWhatTheyRemoveClearAndDeletePrefixAreDropped is
// DeletePrefix and Clear over an L1 that can neither delete a prefix nor be
// emptied, over one that cannot be emptied, and over one that cannot delete a
// prefix.
//
// DeletePrefix removes the prefix from L1 by L1's own prefix delete or by
// emptying L1, and Clear empties L1. Over an L1 that could do neither, both
// removed the keys from L2, returned success, and left L1 serving them, under
// every write policy and for as long as L1 kept them. The tier now offers
// neither where it cannot do it: DeletePrefix is dropped over an L1 that can
// neither delete a prefix nor be emptied, and Clear over one that cannot be
// emptied.
func TestOverAnL1ThatCannotRemoveWhatTheyRemoveClearAndDeletePrefixAreDropped(t *testing.T) {
	cases := []struct {
		name     string
		withhold iqkvs.Capability
		// Whether the tier offers each of them.
		prefixDelete, clear bool
	}{
		{"NeitherPrefixDeleteNorClear", iqkvs.CapPrefixDelete | iqkvs.CapClear, false, false},
		{"NoClear", iqkvs.CapClear, true, false},
		{"NoPrefixDelete", iqkvs.CapPrefixDelete, true, true},
	}
	policies := []struct {
		name string
		opts []tiered.Option
	}{
		{"WriteThrough", nil},
		{"WriteBack", []tiered.Option{tiered.WithWriteBack(8)}},
	}
	for _, c := range cases {
		for _, p := range policies {
			t.Run(c.name+"/"+p.name, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				l1 := keeping
				l1.Withhold = c.withhold
				store := tiered.Wrap(kvtest.NewFake(l1), kvtest.NewFake(keeping), p.opts...)
				defer closeStore(t, store)

				if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
					t.Error(err)
				}
				caps := store.Descriptor().Capabilities
				if got := caps.Has(iqkvs.CapPrefixDelete); got != c.prefixDelete {
					t.Errorf("the tier offers DeletePrefix: %v, want %v", got, c.prefixDelete)
				}
				if got := caps.Has(iqkvs.CapClear); got != c.clear {
					t.Errorf("the tier offers Clear: %v, want %v", got, c.clear)
				}

				// Each key is written, flushed and read, so that L1 has it.
				for _, key := range []string{"p/k", "q"} {
					if err := store.Set(ctx, key, []byte("v")); err != nil {
						t.Fatalf("setting: %v", err)
					}
				}
				if err := store.Flush(ctx); err != nil {
					t.Fatalf("flushing: %v", err)
				}
				wantValue(t, "a key under the prefix before DeletePrefix", store, "p/k", "v")
				wantValue(t, "a key outside it before Clear", store, "q", "v")

				// Refused, or done: a call that returns success has removed
				// the key from both tiers.
				err := store.DeletePrefix(ctx, "p/")
				switch {
				case c.prefixDelete && err != nil:
					t.Errorf("DeletePrefix: %v", err)
				case !c.prefixDelete && !errors.Is(err, iqkvs.ErrUnsupported):
					t.Errorf("DeletePrefix over an L1 that can neither delete a prefix nor be emptied returned %v", err)
				}
				if err == nil {
					wantAbsent(t, "a key under a prefix DeletePrefix removed", store, "p/k")
				}
				err = store.Clear(ctx)
				switch {
				case c.clear && err != nil:
					t.Errorf("Clear: %v", err)
				case !c.clear && !errors.Is(err, iqkvs.ErrUnsupported):
					t.Errorf("Clear over an L1 that cannot be emptied returned %v", err)
				}
				if err == nil {
					wantAbsent(t, "a key Clear removed", store, "q")
				}
			})
		}
	}
}

// TestAFeedOverAnL1ThatCannotBeEmptiedSaysWhatAResetLeaves is a feed's reset
// over an L1 that cannot be emptied.
//
// A reset, a lag, a required resync or a failure of the feed empties L1,
// because the feed cannot say which keys changed. An L1 with no Clear cannot
// be emptied, so its entries stay and go on being served, and the notes say
// so rather than leaving a caller to believe what the package documentation
// says a feed does.
func TestAFeedOverAnL1ThatCannotBeEmptiedSaysWhatAResetLeaves(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	withoutClear := keeping
	withoutClear.Withhold = iqkvs.CapClear
	l2 := kvtest.NewFake(keeping)
	if err := l2.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	events := make(chan iqkvs.Event)
	store := tiered.Wrap(kvtest.NewFake(withoutClear), l2, tiered.WithInvalidationFeed(sentFeed(events)))
	defer closeStore(t, store)

	wantValue(t, "a read that fills L1", store, "k", "old")
	if err := l2.Set(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("changing the key behind the tier: %v", err)
	}
	// The count of invalidations does not move for an L1 that was not
	// emptied, so the reset is sent and then a key event behind it, which is
	// acted on only after the reset has been.
	before := store.Invalidations()
	events <- iqkvs.Event{Type: iqkvs.EventReset}
	events <- iqkvs.Event{Type: iqkvs.EventPut, Key: "other"}
	awaitInvalidation(t, store, before)
	wantValue(t, "a read after a reset over an L1 that cannot be emptied", store, "k", "old")

	notes := strings.Join(store.Descriptor().Notes, "\n")
	const says = "L1 cannot be emptied, so a reset, a lag, a required resync or a failure of the feed"
	if !strings.Contains(notes, says) {
		t.Errorf("the notes do not say what a reset leaves in an L1 that cannot be emptied:\n%s", notes)
	}
}

func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	for name, opts := range map[string][]tiered.Option{
		"through": nil,
		"around":  {tiered.WithWritePolicy(tiered.WriteAround)},
		"back":    {tiered.WithWriteBack(8)},
	} {
		t.Run(name, func(t *testing.T) {
			store := tiered.Wrap(
				kvtest.NewFake(kvtest.FakeOptions{}),
				kvtest.NewFake(kvtest.FakeOptions{}),
				opts...,
			)
			defer closeStore(t, store)

			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Error(err)
			}
			published := store.Features().Capabilities()
			methods := iqkvs.FeatureSetOf(store).Capabilities()
			if extra := published &^ methods; extra != 0 {
				t.Errorf("the tier publishes %v, which its own type has no method for", extra)
			}
		})
	}
}

// TestTheLimitsAreTheTighterOfTheTwoTiers, because every value this store
// serves has been through L1.
func TestTheLimitsAreTheTighterOfTheTwoTiers(t *testing.T) {
	l1 := kvtest.NewFake(kvtest.FakeOptions{Limits: &iqkvs.Limits{MaxValueBytes: 1024}})
	l2 := kvtest.NewFake(kvtest.FakeOptions{Limits: &iqkvs.Limits{MaxValueBytes: 1 << 20}})
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	if got := store.Descriptor().Limits.MaxValueBytes; got != 1024 {
		t.Errorf("the tier publishes a value limit of %d, and L1 accepts %d", got, 1024)
	}
}

// TestTheNotesSayWhatEachTierIs, because a caller who reads eventual, volatile
// and may evict has no way to tell a tiered store from a bad one.
func TestTheNotesSayWhatEachTierIs(t *testing.T) {
	store := tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{}),
		kvtest.NewFake(kvtest.FakeOptions{}),
	)
	defer closeStore(t, store)

	notes := strings.Join(store.Descriptor().Notes, "\n")
	for _, want := range []string{"L1 is", "L2 is", "write-through", "one L2 read fills L1"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not mention %q:\n%s", want, notes)
		}
	}
}

// TestTheNotesNameWhatInvalidatesL1, for each mechanism that can be configured.
//
// L2's own watch is the one that was missed: its feed was built after the
// descriptor, so a tier that watched L2 said in its notes that nothing but an
// explicit call invalidated L1, which is the note for a tier whose staleness
// has no bound.
func TestTheNotesNameWhatInvalidatesL1(t *testing.T) {
	const byAFeed = "L1 is invalidated by a feed"
	cases := []struct {
		name string
		opt  []tiered.Option
		want string
	}{
		{"Nothing", nil, "nothing invalidates L1 but an explicit call"},
		{"Bound", []tiered.Option{tiered.WithL1TTL(time.Minute)}, "L1 entries are bounded at 1m0s"},
		{"Feed", []tiered.Option{tiered.WithInvalidationFeed(func(context.Context) iter.Seq2[iqkvs.Event, error] {
			return func(func(iqkvs.Event, error) bool) {}
		})}, byAFeed},
		{"Watch", []tiered.Option{tiered.WithWatchInvalidation()}, byAFeed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}), c.opt...)
			defer closeStore(t, store)

			notes := strings.Join(store.Descriptor().Notes, "\n")
			if !strings.Contains(notes, c.want) {
				t.Errorf("the notes do not say %q:\n%s", c.want, notes)
			}
		})
	}
}

// TestTheNotesSayWhenAReadFillsL1, which depends on whether L2 can report an
// expiry, hold one, both or neither, on whether L1 can hold one, and on the
// bound: a fill writes L1 only under an expiry L2 reports, or plainly from an
// L2 that holds none, and never from an L2 that can give a value an expiry and
// cannot report one, bound or no bound; under the bound every copy needs an
// expiry, so an L1 that cannot hold one is filled by no read, and with no bound
// such an L1 takes only a copy with no expiry. A value with no expiry, and
// where L2 can hold one a value with an hour left, is read through each tier,
// and whether L1 then holds each is held to what the notes say.
//
// The notes said that L2 fills L1 whatever L2 was, and that one L2 read fills
// L1 however many callers missed, over an L2 from which no read fills it, and
// over an L1 that cannot hold an expiry under the bound, which no read fills.
func TestTheNotesSayWhenAReadFillsL1(t *testing.T) {
	const (
		never     = "one L2 read answers however many callers missed"
		always    = "one L2 read fills L1 however many callers missed"
		sometimes = "one L2 read fills L1, where a read fills it, however many callers missed"
	)
	const (
		reportedFills = "which fills L1 with the value for no longer than L2 reports it has left"
		noExpiryFills = "which fills L1 only with a value L2 reports has no expiry, because L1 cannot hold one"
		plainFills    = "falls through to L2, which fills L1\n"
		hiddenFills   = "and no read fills L1, because L2 can give a value an expiry and cannot report one"
		boundFills    = "and no read fills L1, because L1 cannot hold an expiry and every copy would need the bound's"
	)
	holds := func() *kvtest.Fake { return kvtest.NewFake(kvtest.FakeOptions{}) }
	holdsNone := func() *kvtest.Fake { return kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapTTL}) }
	// Each L2 comes with the writer that gives a value an expiry, nil where
	// it holds none.
	reported := func() (iqkvs.Store, iqkvs.TTLWriter) { f := holds(); return f, f }
	noneHeld := func() (iqkvs.Store, iqkvs.TTLWriter) { return holdsNone(), nil }
	hidden := func() (iqkvs.Store, iqkvs.TTLWriter) { u := unreportedExpiryL2{f: holds()}; return u, u }
	bound := []tiered.Option{tiered.WithL1TTL(time.Minute)}
	cases := []struct {
		name string
		l1   func() *kvtest.Fake
		l2   func() (iqkvs.Store, iqkvs.TTLWriter)
		opt  []tiered.Option
		// filled and filledExpiring are whether a read leaves in L1 a value
		// with no expiry and one with an hour left.
		filled, filledExpiring bool
		want                   []string
	}{
		{"Reported", holds, reported, nil, true, true, []string{reportedFills, sometimes}},
		{"ReportedUnderABound", holds, reported, bound, true, true, []string{reportedFills, sometimes}},
		{"NoneHeld", holds, noneHeld, nil, true, false, []string{plainFills, always}},
		{"NoneHeldUnderABound", holds, noneHeld, bound, true, false, []string{plainFills, always}},
		{"Hidden", holds, hidden, nil, false, false, []string{hiddenFills, never}},
		{"HiddenUnderABound", holds, hidden, bound, false, false, []string{hiddenFills, never}},
		{"ReportedOverAnL1WithNoExpiry", holdsNone, reported, nil, true, false, []string{noExpiryFills, sometimes}},
		{"ReportedOverAnL1WithNoExpiryUnderABound", holdsNone, reported, bound, false, false, []string{boundFills, never}},
		{"NoneHeldOverAnL1WithNoExpiry", holdsNone, noneHeld, nil, true, false, []string{plainFills, always}},
		{"NoneHeldOverAnL1WithNoExpiryUnderABound", holdsNone, noneHeld, bound, false, false, []string{boundFills, never}},
		{"HiddenOverAnL1WithNoExpiry", holdsNone, hidden, nil, false, false, []string{hiddenFills, never}},
		{"HiddenOverAnL1WithNoExpiryUnderABound", holdsNone, hidden, bound, false, false, []string{boundFills, never}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			l1 := c.l1()
			l2, expires := c.l2()
			if err := l2.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			if expires != nil {
				if err := expires.SetTTL(ctx, "e", []byte("v"), time.Hour); err != nil {
					t.Fatal(err)
				}
			}
			store := tiered.Wrap(l1, l2, c.opt...)
			defer closeStore(t, store)

			notes := strings.Join(store.Descriptor().Notes, "\n")
			for _, want := range c.want {
				if !strings.Contains(notes+"\n", want) {
					t.Errorf("the notes do not say %q:\n%s", want, notes)
				}
			}
			wantValue(t, "a read through the tier", store, "k", "v")
			if _, found, err := l1.Get(ctx, "k"); err != nil || found != c.filled {
				t.Errorf("after a read through the tier L1 holds the key: %v (err=%v), and the notes say it does: %v",
					found, err, c.filled)
			}
			if expires == nil {
				return
			}
			wantValue(t, "a read through the tier of a value with an expiry", store, "e", "v")
			if _, found, err := l1.Get(ctx, "e"); err != nil || found != c.filledExpiring {
				t.Errorf("after a read through the tier of a value with an expiry L1 holds the key: %v (err=%v), "+
					"and the notes say it does: %v", found, err, c.filledExpiring)
			}
		})
	}
}
