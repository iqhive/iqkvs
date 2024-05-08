package memory

import (
	"bytes"
	"context"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory/internal/evict"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// This file is an internal test because the property it protects is an
// agreement between three things that are not all exported: what
// [Config.MaxKeyBytes] documents, what [Config.Validate] refuses, and what
// [store.descriptor] publishes. The capability the bound hangs off is read
// through [storeCapabilities], which is unexported, and the descriptor is
// reached through the four constructors, which are not all one type.

// A configured item limit larger than the store can keep is refused when the
// configuration is checked, rather than accepted and narrowed to what the store
// can keep.
//
// The defect: MaxValueBytes set to one gibibyte validated, every constructor
// built a store, the descriptor published the image format's bound, and a value
// well under the configured limit was refused at the write. A caller's limit was
// narrowed by a large factor with nothing at the field, in the descriptor or in
// the error to say it had happened, which is the same shape as a field a caller
// sets and the store never reads.
//
// Refusing is the answer the rest of the codebase gives to a bound the format
// imposes: driver/file refuses MaxKeyBytes and MaxValueBytes above what its
// envelope can name, in Validate, before the store is opened.
//
// Both roles are asked because the bound belongs to the image format rather
// than to any table, so a refusal that reached one front end and not the other
// would be a store that honoured the field depending on which constructor was
// called.
func TestALimitLargerThanTheStoreCanKeepIsRefused(t *testing.T) {
	if storeCapabilities()&iqkvs.CapImage == 0 {
		t.Skip("no store here can be written out as an image, so the format's bound does not apply")
	}

	for _, over := range []int{MaxImageItemBytes + 1, 1 << 30, math.MaxInt} {
		for _, field := range []struct {
			name string
			cfg  Config
		}{
			{"MaxKeyBytes", Config{MaxKeyBytes: over}},
			{"MaxValueBytes", Config{MaxValueBytes: over}},
		} {
			t.Run(field.name+"/"+strconv.Itoa(over), func(t *testing.T) {
				for _, role := range []EngineKind{EngineCOW, EngineStriped} {
					err := field.cfg.Validate(role)
					if err == nil {
						t.Fatalf("as a %s store, a limit of %d was accepted, and this store can keep %d",
							role, over, MaxImageItemBytes)
					}
					if !errors.Is(err, iqkvs.ErrInvalidArgument) {
						t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
					}
					if !strings.Contains(err.Error(), field.name) {
						t.Errorf("the refusal does not name %s, so the caller cannot tell which field to change: %v",
							field.name, err)
					}
					// The bound is in the message because a refusal that says
					// only "too large" leaves the caller guessing at the number
					// they are allowed, which is the number this store has been
					// silently substituting all along.
					if !strings.Contains(err.Error(), strconv.Itoa(MaxImageItemBytes)) {
						t.Errorf("the refusal does not say what the store can keep: %v", err)
					}
				}
				// Every door, not the one the error was written for. All four
				// constructors reach Validate, and a caller who never calls it
				// gets the panic its documentation promises rather than a store
				// with a limit it did not ask for.
				assertConstructorsPanic(t, field.cfg)
			})
		}
	}
}

// A limit of exactly what the store can keep is accepted, because refusing it
// would throw away a length the image format can carry and would make the
// refusal above off by one in the other direction.
func TestALimitOfExactlyWhatTheStoreCanKeepIsAccepted(t *testing.T) {
	cfg := Config{MaxKeyBytes: MaxImageItemBytes, MaxValueBytes: MaxImageItemBytes}
	for _, role := range []EngineKind{EngineCOW, EngineStriped} {
		if err := cfg.Validate(role); err != nil {
			t.Errorf("as a %s store, a limit of exactly %d was refused: %v",
				role, MaxImageItemBytes, err)
		}
	}
}

// assertConstructorsPanic checks that every public constructor refuses cfg, so
// that a refusal added to Validate cannot reach one front end and miss another.
func assertConstructorsPanic(t *testing.T, cfg Config) {
	t.Helper()
	assertTheseConstructorsPanic(t, cfg, true)
}

// assertTheseConstructorsPanic is [assertConstructorsPanic] for a configuration
// the cache constructors may accept.
//
// Those two fill in an eviction policy and a bound before they validate,
// because asking for them is asking for eviction, so a field that is refused
// only outside bounded mode is refused by the unbounded constructors and
// honoured by these. An admission filter is exactly that field: naming one and
// nothing else selects a striped table, which displaces nothing, and names a
// filter a cache runs.
func assertTheseConstructorsPanic(t *testing.T, cfg Config, includingCaches bool) {
	t.Helper()
	cases := []struct {
		name  string
		build func()
	}{
		{"NewReadMostly", func() { _ = NewReadMostly(cfg) }},
		{"NewBalanced", func() { _ = NewBalanced(cfg) }},
	}
	if includingCaches {
		cases = append(cases,
			struct {
				name  string
				build func()
			}{"NewReadMostlyCache", func() { _ = NewReadMostlyCache(cfg) }},
			struct {
				name  string
				build func()
			}{"NewBalancedCache", func() { _ = NewBalancedCache(cfg) }},
		)
	}
	for _, c := range cases {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s built a store from a configuration Validate refuses", c.name)
				}
			}()
			c.build()
		}()
	}
}

// Splitting the validation in two left every field still checked, and left the
// shared half saying nothing about a store of bytes.
func TestSplittingTheValidationLeftEveryFieldChecked(t *testing.T) {
	on := true
	for _, c := range []struct {
		name string
		cfg  Config
		// shared is whether the fields this case sets mean the same thing to
		// every store built from a Config, which is what decides which half
		// has to refuse it.
		shared bool
	}{
		{"expected entries", Config{ExpectedEntries: -1}, true},
		{"shards", Config{Shards: -1}, true},
		{"max entries", Config{MaxEntries: -1}, true},
		{"sweep interval", Config{Expiration: ExpirationConfig{SweepInterval: -1}}, true},
		{"sweep budget", Config{Expiration: ExpirationConfig{SweepBudget: -1}}, true},
		// A statistics mode neither constant names. It is shared because both
		// stores read this field by comparing it with StatsExact, so an
		// out-of-range value is off on both, and a caller who asked for
		// counting gets a store that counts nothing.
		{"statistics mode out of range", Config{Stats: StatsExact + 1}, true},

		{"max key bytes negative", Config{MaxKeyBytes: -1}, false},
		{"max value bytes negative", Config{MaxValueBytes: -1}, false},
		{"max value bytes above the bound", Config{MaxValueBytes: math.MaxInt}, false},
		{"watch buffer", Config{WatchBuffer: -1}, false},

		{"unknown eviction policy", Config{Eviction: "no such policy", MaxEntries: 1}, false},
		{"eviction without a bound", Config{Eviction: "lru"}, false},
		{"eviction on a table that keeps everything", Config{Eviction: "lru", MaxEntries: 1, Engine: EngineCOW}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, role := range []EngineKind{EngineCOW, EngineStriped} {
				if err := c.cfg.Validate(role); err == nil {
					t.Errorf("as a %s store, %+v was accepted", role, c.cfg)
				}
			}
			switch err := c.cfg.ValidateShared(); {
			case c.shared && err == nil:
				t.Errorf("%+v means the same thing to every store built from it and the shared half accepts it",
					c.cfg)
			case !c.shared && err != nil:
				t.Errorf("the shared half answers a question about a store of bytes, which is what the split "+
					"exists to stop: %v", err)
			}
		})
	}
	// Common fields must remain usable without byte-store-specific options. The
	// shared half has to accept these or that store cannot be configured at
	// all, and this is what stops the split being kept by refusing everything.
	usable := Config{
		ExpectedEntries: 1 << 10, Shards: 8, MaxEntries: 1 << 20,
		Expiration: ExpirationConfig{SweepInterval: time.Second, SweepBudget: 8},
	}
	if err := usable.ValidateShared(); err != nil {
		t.Errorf("a configuration of nothing but honoured fields was refused by the shared half: %v", err)
	}
	// And a byte store's own fields do not make the shared half refuse, whatever
	// they say, because it is not the half that knows what they mean.
	bytesOnly := Config{
		MaxValueBytes: math.MaxInt, WatchBuffer: -1, CheckContext: &on,
		Eviction: "no such policy",
	}
	if err := bytesOnly.ValidateShared(); err != nil {
		t.Errorf("the shared half refused a store of bytes' own fields: %v", err)
	}
}

// Every strategy [SweeperStrategies] offers is accepted by every table, and by
// both roles.
//
// The list is walked rather than the names being written out here, so that a
// strategy added to it cannot arrive unreachable: a name offered by the
// configuration and refused by it is a column the bake-off cannot fill, which
// is the state this criterion started in and the one this test now stops
// coming back.
//
// Every registered kind is asked rather than one of each role, because a
// strategy chooses the schedule a store sweeps on and nothing a particular
// table implements, so a refusal that depended on the table would mean the
// option had been wired to one arrangement instead of to the store.
func TestEveryStrategyIsAcceptedByEveryTable(t *testing.T) {
	for _, name := range SweeperStrategies() {
		t.Run(name, func(t *testing.T) {
			cfg := Config{Expiration: ExpirationConfig{Sweeper: name}}
			for _, kind := range EngineKinds() {
				cfg.Engine = kind
				for _, role := range []EngineKind{EngineCOW, EngineStriped} {
					err := cfg.Validate(role)
					if err == nil {
						continue
					}
					// A table with no snapshot cannot serve the read-mostly
					// role, and that refusal is not about this field.
					if strings.Contains(err.Error(), "Expiration.Sweeper") {
						t.Errorf("as a %s store on %s, the %s strategy was refused: %v",
							roleName(role), kind, name, err)
					}
				}
			}
		})
	}
}

// The admission filter that exists can be named.
//
// There is one filter and memory/internal/evict keeps no register of its
// filters, so this asks the one that exists rather than walking a list that is
// not there. A second filter is added to [AdmissionFilters] in the commit that
// adds it to that package, and this test is where the name it answers to is
// checked against the name a caller has to write.
func TestAdmissionFiltersReachEveryFilterTheEvictPackageHas(t *testing.T) {
	var filter evict.Admission = evict.NewTinyLFU(evict.Config{Capacity: 1})
	if !slices.Contains(AdmissionFilters(), filter.Name()) {
		t.Errorf("the configuration offers %v, and the %s filter is implemented and cannot be "+
			"asked for", AdmissionFilters(), filter.Name())
	}
	seen := map[string]bool{}
	for _, name := range AdmissionFilters() {
		if name == "" {
			t.Error("the empty name is in the list, and it means no filter at all rather than one of them")
		}
		if seen[name] {
			t.Errorf("%s is offered twice", name)
		}
		seen[name] = true
	}
}

// Every constructor that can build an evicting store must actually reach the
// admission filter, and the store it builds must actually run it.
//
// This is the test the last round did not have, and its absence is what let a
// filter be implemented, tested, documented and refused by its own validation
// at the same time: [Config.Validate] still carried a not-implemented-yet arm
// that the change making the table run filters was supposed to delete, so every
// one of these constructors panicked on the option. Reaching the option is
// therefore only half of what is checked here. The other half is that the store
// which comes back is one that turns writes away, because a constructor that
// accepted the field and dropped it on the way to the table would pass a test
// that only stopped at the panic.
func TestEveryPublicConstructorReachesAnAdmissionFilter(t *testing.T) {
	cfg := Config{
		Eviction:   EvictionPolicies()[0],
		Admission:  AdmissionFilters()[0],
		MaxEntries: 1 << 10,
		Shards:     1,
	}
	// A store here is the portable interface plus the two methods this
	// property is about, so that one body can ask the same questions of three
	// unrelated concrete types.
	type filteredStore interface {
		iqkvs.Store
		Descriptor() iqkvs.Descriptor
		Stats() iqkvs.Stats
		Close() error
	}
	for _, c := range []struct {
		name  string
		build func() filteredStore
	}{
		{"NewBalanced", func() filteredStore { return NewBalanced(cfg) }},
		{"NewBalancedCache", func() filteredStore { return NewBalancedCache(cfg) }},
		{"NewReadMostlyCache", func() filteredStore { return NewReadMostlyCache(cfg) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := cfg.Validate(EngineStriped); err != nil {
				t.Fatalf("a bounded configuration naming a filter is refused: %v", err)
			}
			st := c.build()
			t.Cleanup(func() { _ = st.Close() })
			if d := st.Descriptor(); !strings.Contains(d.Implementation, cfg.Admission) {
				t.Errorf("the store does not name the filter it was given: %q", d.Implementation)
			}
			// A resident set that is asked for, then a flood of keys that are
			// not: with a filter running, most of the flood is turned away, and
			// the refusal is the filter's rather than the bound's.
			ctx := testutil.CleanupContext(t)
			for i := range 1 << 10 {
				_ = st.Set(ctx, "w"+strconv.Itoa(i), []byte("v"))
			}
			for range 200 {
				for i := range 1 << 10 {
					_, _, _ = st.Get(ctx, "w"+strconv.Itoa(i))
				}
			}
			refused := 0
			for i := range 1 << 12 {
				err := st.Set(ctx, "cold"+strconv.Itoa(i), []byte("v"))
				if err == nil {
					continue
				}
				if !errors.Is(err, ErrNotAdmitted) {
					t.Fatalf("a write was refused with %v, which is not the filter's refusal", err)
				}
				refused++
			}
			if refused == 0 {
				t.Error("the store took every write, so the filter it names is not deciding anything")
			}
			if got := st.Stats().NotAdmitted; got != uint64(refused) {
				t.Errorf("the filter refused %d writes and Stats reports NotAdmitted %d",
					refused, got)
			}
		})
	}
}

// The refusal a filter makes has to be nameable from outside the module, and
// has to be distinguishable from the refusal a bound makes.
//
// The two want different answers: a capacity refusal wants a larger bound or a
// policy that evicts, and an admission refusal wants a key the workload asks
// for more than once. The error that carries the difference lives in an
// internal package, so without [ErrNotAdmitted] a caller could read the
// difference in the message and never match it; and [iqkvs.Stats] counted both
// under a Rejected documented as capacity alone.
func TestAnAdmissionRefusalIsNameableAndCountedApartFromACapacityRefusal(t *testing.T) {
	ctx := testutil.CleanupContext(t)

	filtered := NewBalancedCache(Config{
		Eviction: "lru", Admission: "tinylfu", MaxEntries: 64, Shards: 1,
	})
	t.Cleanup(func() { _ = filtered.Close() })
	for i := range 128 {
		_ = filtered.Set(ctx, "w"+strconv.Itoa(i), []byte("v"))
	}
	for range 200 {
		for i := range 128 {
			_, _, _ = filtered.Get(ctx, "w"+strconv.Itoa(i))
		}
	}
	var admission error
	for i := range 1 << 10 {
		if err := filtered.Set(ctx, "cold"+strconv.Itoa(i), []byte("v")); err != nil {
			admission = err
		}
	}
	if admission == nil {
		t.Fatal("the filter refused nothing, so there is no refusal to name")
	}
	if !errors.Is(admission, ErrNotAdmitted) {
		t.Errorf("the filter's refusal cannot be matched with ErrNotAdmitted: %v", admission)
	}
	if !errors.Is(admission, iqkvs.ErrCapacity) {
		t.Errorf("the filter's refusal no longer wraps ErrCapacity, so a caller that already "+
			"handles a full cache stops handling this one: %v", admission)
	}
	if st := filtered.Stats(); st.NotAdmitted == 0 || st.Rejected < st.NotAdmitted {
		t.Errorf("a filter refusal is counted as Rejected %d and NotAdmitted %d",
			st.Rejected, st.NotAdmitted)
	}

	// The other half: a store that refuses for want of room and has no filter
	// must not answer to the filter's error or fill the filter's counter.
	full := NewBalancedCache(Config{Eviction: "reject", MaxEntries: 8, Shards: 1})
	t.Cleanup(func() { _ = full.Close() })
	var capacity error
	for i := range 64 {
		if err := full.Set(ctx, "c"+strconv.Itoa(i), []byte("v")); err != nil {
			capacity = err
		}
	}
	if capacity == nil {
		t.Fatal("a store bounded at eight took sixty-four keys")
	}
	if errors.Is(capacity, ErrNotAdmitted) {
		t.Errorf("a refusal for want of room answers to the filter's error: %v", capacity)
	}
	if st := full.Stats(); st.Rejected == 0 || st.NotAdmitted != 0 {
		t.Errorf("a refusal for want of room is counted as Rejected %d and NotAdmitted %d",
			st.Rejected, st.NotAdmitted)
	}
}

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
