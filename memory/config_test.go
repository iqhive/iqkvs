package memory

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/evict"
	"github.com/iqhive/iqkvs/memory/internal/expire"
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

// The refusal does not depend on which table was asked for, because the bound
// belongs to the image format and to the front end that writes it rather than
// to any engine.
//
// It is asked of every registered kind for the reason the previous round
// learned the hard way: an unconditional claim about a store survived several
// reviews because nobody put it to more than the one engine they had in front
// of them. Nothing is constructed here, so the sweep costs a call each.
func TestTheLimitIsRefusedWhateverEngineWasAskedFor(t *testing.T) {
	for _, kind := range EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			// The bound is checked before the engine is resolved, so an
			// evicting kind needs no policy or bound here to reach it. If that
			// order ever changes, this test sees a refusal that names something
			// else and says so.
			cfg := Config{Engine: kind, MaxValueBytes: MaxImageItemBytes + 1}
			for _, role := range []EngineKind{EngineCOW, EngineStriped} {
				err := cfg.Validate(role)
				if err == nil {
					t.Fatalf("as a %s store on the %s table, a limit above %d was accepted",
						role, kind, MaxImageItemBytes)
				}
				if !strings.Contains(err.Error(), "MaxValueBytes") {
					t.Errorf("as a %s store on the %s table, the refusal is about something else: %v",
						role, kind, err)
				}
			}
		})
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

// Whatever limit a caller sets and this package accepts is the limit the
// descriptor publishes, so a limit is never narrowed without the caller being
// told.
//
// This is the property the two halves above exist to keep, stated once over
// every input rather than as two lists that could drift apart: for any
// configuration, either it is refused, or the number the caller wrote is the
// number the store publishes. The tree this test was written against failed it
// at MaxImageItemBytes+1 and above, where Validate returned nil and the
// descriptor published the format's bound instead.
//
// The default configuration is used with one field changed at a time, because
// the defect needed nothing else set and a test that reached it only under some
// particular shard count or engine would be pinning the configuration rather
// than the property.
func TestAnAcceptedItemLimitIsPublishedUnchanged(t *testing.T) {
	for _, configured := range []int{
		1, 64, MaxImageItemBytes - 1, MaxImageItemBytes, MaxImageItemBytes + 1, 1 << 30, math.MaxInt,
	} {
		t.Run(strconv.Itoa(configured), func(t *testing.T) {
			cfg := Config{MaxKeyBytes: configured, MaxValueBytes: configured}

			cow, striped := cfg.Validate(EngineCOW), cfg.Validate(EngineStriped)
			if (cow == nil) != (striped == nil) {
				t.Fatalf("a limit of %d is accepted for one role and not the other: read-mostly %v, balanced %v",
					configured, cow, striped)
			}
			if cow != nil {
				// Refused, which is the other way this property can be kept,
				// and the constructors have to agree with the refusal or the
				// configuration reaches a store anyway.
				assertConstructorsPanic(t, cfg)
				return
			}

			for _, c := range constructors(t, cfg) {
				d := c.store.Descriptor()
				if d.Limits.MaxKeyBytes != configured {
					t.Errorf("%s: MaxKeyBytes was configured as %d and is published as %d",
						c.name, configured, d.Limits.MaxKeyBytes)
				}
				if d.Limits.MaxValueBytes != configured {
					t.Errorf("%s: MaxValueBytes was configured as %d and is published as %d",
						c.name, configured, d.Limits.MaxValueBytes)
				}
			}
		})
	}
}

// A caller who sets no limit is told the one the store enforces anyway, which
// is what the field's documentation now says and what the write path does.
//
// Zero used to be documented as no limit at all. It has not meant that since the
// store began refusing what it could not save, so the assertion is that zero is
// published as the enforced bound rather than as zero: a caller who reads zero
// as permission to send anything is reading a promise nothing keeps.
func TestNoConfiguredLimitPublishesTheOneTheStoreEnforces(t *testing.T) {
	if err := (Config{}).Validate(EngineCOW); err != nil {
		t.Fatalf("the zero configuration is documented as usable and was refused: %v", err)
	}
	for _, c := range constructors(t, Config{}) {
		d := c.store.Descriptor()
		if d.Limits.MaxKeyBytes != MaxImageItemBytes || d.Limits.MaxValueBytes != MaxImageItemBytes {
			t.Errorf("%s: an unset limit publishes key %d and value %d, and the store enforces %d",
				c.name, d.Limits.MaxKeyBytes, d.Limits.MaxValueBytes, MaxImageItemBytes)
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

// The rule about how large a configured item limit may be is asked through one
// predicate, so that it cannot be written down a second time in different
// words.
//
// The defect this protects against had exactly that shape and shipped for a
// round. [checkItemBytes] was written as the predicate that asks a given set of
// capabilities what they bound an item to, and [Config.Validate] went on
// refusing through a copy of the rule written inline against
// [storeCapabilities]. The two then said different things about the same
// configuration, and the caller reached the copy, which is the one that asks
// whether package memory's byte store can be written out as an image rather
// than whether the store being configured can.
//
// Equality of the whole error is the assertion rather than equality of the
// message alone, because a second copy of the rule that happened to agree on
// the wording could still differ in the operation, the driver, the kind or the
// retry, and a caller matching on those would be told a different thing by the
// two doors onto the same rule.
func TestTheItemLimitRuleIsAskedThroughOnePredicate(t *testing.T) {
	bound := maxItemBytes(0, storeCapabilities())
	if bound == 0 {
		t.Skip("nothing about this store's capabilities bounds an item, so there is no rule to duplicate")
	}
	for _, cfg := range []Config{
		{MaxKeyBytes: bound + 1},
		{MaxValueBytes: bound + 1},
		{MaxKeyBytes: bound + 1, MaxValueBytes: bound + 1},
		{MaxValueBytes: math.MaxInt},
	} {
		want := checkItemBytes(cfg, storeCapabilities())
		if want == nil {
			t.Fatalf("the predicate accepts %+v, which this test exists to see refused", cfg)
		}
		for _, role := range []EngineKind{EngineCOW, EngineStriped} {
			got := cfg.Validate(role)
			if got == nil {
				t.Fatalf("as a %s store, %+v was accepted while the predicate refuses it", role, cfg)
			}
			var gotOp, wantOp *iqkvs.OpError
			if !errors.As(got, &gotOp) || !errors.As(want, &wantOp) {
				t.Fatalf("a configuration refusal is not an *iqkvs.OpError: %v, %v", got, want)
			}
			if gotOp.Error() != wantOp.Error() {
				t.Errorf("as a %s store, Validate refuses %+v in different words from the predicate:\n\tValidate:  %v\n\tpredicate: %v",
					role, cfg, gotOp, wantOp)
			}
			if gotOp.Operation != wantOp.Operation || gotOp.Driver != wantOp.Driver ||
				gotOp.Kind != wantOp.Kind || gotOp.Retry != wantOp.Retry {
				t.Errorf("as a %s store, the two refusals of %+v differ in what a caller matches on: %+v against %+v",
					role, cfg, gotOp, wantOp)
			}
		}
	}
}

// Splitting the validation in two left every field still checked, and left the
// shared half saying nothing about a store of bytes.
//
// [Config.Validate] is the byte store's door and [Config.ValidateShared] is the
// half memory/generic asks, because that store honours some of these fields and
// has no bytes, no image, no watch, no managed writer and no eviction policy to
// answer for the rest. A split like that goes wrong in two directions and this
// checks both. A check dropped on the way through would be a configuration that
// used to be refused and is now built, which nothing else here would notice.
// A byte store's check left in the shared half would be the defect the split
// exists to fix, still live and now harder to see.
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
		// A statistics mode no constant names. It is shared because both
		// stores select their counters by this field, and the only counters
		// such a value could be given without lying are the ones that count
		// nothing, so a caller who asked for counting would get a store that
		// counts nothing.
		{"statistics mode out of range", Config{Stats: StatsSampled + 1}, true},
		// A sampling shift outside the range the criterion names, or
		// beside a mode that never reads one. Shared because both stores build
		// the sampled counters at the shift, and a shift on a store that
		// counts every read, or none, is a field nothing reads whichever store
		// it is.
		{"sample shift below the range", Config{Stats: StatsSampled, StatsSampleShift: 6}, true},
		{"sample shift above the range", Config{Stats: StatsSampled, StatsSampleShift: 9}, true},
		{"sample shift negative", Config{Stats: StatsSampled, StatsSampleShift: -1}, true},
		{"sample shift beside exact", Config{Stats: StatsExact, StatsSampleShift: 7}, true},
		{"sample shift beside off", Config{StatsSampleShift: 8}, true},

		{"max key bytes negative", Config{MaxKeyBytes: -1}, false},
		{"max value bytes negative", Config{MaxValueBytes: -1}, false},
		{"max value bytes above the bound", Config{MaxValueBytes: math.MaxInt}, false},
		{"watch buffer", Config{WatchBuffer: -1}, false},
		{"queue depth", Config{Writer: WriterConfig{QueueDepth: -1}}, false},
		{"queue policy out of range", Config{Writer: WriterConfig{QueueDepth: 1, WhenFull: QueueReject + 1}}, false},
		{"queue policy without a queue", Config{Writer: WriterConfig{WhenFull: QueueReject}}, false},
		{"unknown eviction policy", Config{Eviction: "no such policy", MaxEntries: 1}, false},
		{"eviction without a bound", Config{Eviction: "lru"}, false},
		{"eviction on a table that keeps everything", Config{Eviction: "lru", MaxEntries: 1, Engine: EngineCOW}, false},
		// A seed with nothing to seed. It is the byte store's own because the
		// policy and the filter it seeds are the bounded byte table's, and a
		// bound on its own does not select that table.
		{"eviction seed without a policy", Config{EvictionSeed: 1, MaxEntries: 1}, false},
		{
			"a queue in front of an evicting table",
			Config{
				Engine: EngineBounded, Eviction: "lru", MaxEntries: 1,
				Writer: WriterConfig{QueueDepth: 1},
			},
			false,
		},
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
		Stats:      StatsSampled, StatsSampleShift: 8,
	}
	if err := usable.ValidateShared(); err != nil {
		t.Errorf("a configuration of nothing but honoured fields was refused by the shared half: %v", err)
	}
	// And a byte store's own fields do not make the shared half refuse, whatever
	// they say, because it is not the half that knows what they mean.
	bytesOnly := Config{
		MaxValueBytes: math.MaxInt, WatchBuffer: -1, CheckContext: &on,
		Writer: WriterConfig{QueueDepth: -1}, Eviction: "no such policy", EvictionSeed: 1,
	}
	if err := bytesOnly.ValidateShared(); err != nil {
		t.Errorf("the shared half refused a store of bytes' own fields: %v", err)
	}
}

// Unknown enum values must retain their numeric identity in diagnostics.
// Reporting a valid name would describe a rejected configuration as correctly
// set. Valid constants must still keep their own names.
func TestAValueNoConstantNamesIsReportedAsItselfNotAsAValidOne(t *testing.T) {
	for _, c := range []struct {
		name    string
		valid   map[string]string
		unknown map[int]string
	}{
		{
			"QueueFullPolicy",
			map[string]string{"block": QueueBlock.String(), "reject": QueueReject.String()},
			map[int]string{
				int(QueueReject) + 1: QueueFullPolicy(QueueReject + 1).String(),
				42:                   QueueFullPolicy(42).String(),
				255:                  QueueFullPolicy(255).String(),
			},
		},
		{
			"StatsMode",
			map[string]string{"off": StatsOff.String(), "exact": StatsExact.String(), "sampled": StatsSampled.String()},
			map[int]string{
				int(StatsSampled) + 1: StatsMode(StatsSampled + 1).String(),
				42:                    StatsMode(42).String(),
				255:                   StatsMode(255).String(),
			},
		},
		{
			"EngineKind",
			map[string]string{"default": EngineDefault.String(), "cow": EngineCOW.String()},
			map[int]string{
				len(EngineKinds()): EngineKind(len(EngineKinds())).String(),
				200:                EngineKind(200).String(),
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			for want, got := range c.valid {
				if got != want {
					t.Errorf("a constant is named %q and should be %q, so this test would pass on a "+
						"stringer that names nothing at all", got, want)
				}
			}
			for value, got := range c.unknown {
				if !strings.Contains(got, strconv.Itoa(value)) {
					t.Errorf("the value %d is reported as %q, which does not say which value it is",
						value, got)
				}
				for valid := range c.valid {
					if got == valid {
						t.Errorf("the value %d is reported as %q, which is a value the caller did not "+
							"set and which would have been accepted", value, got)
					}
				}
			}
		})
	}
}

// A refusal of a queue policy this package does not have names the value the
// caller set.
//
// The stringer above is what makes this possible, and this is the other half:
// the property is about what a caller reads, so it is asked of the door they
// reach rather than of the function the message is built from. Both queue
// depths are asked because the two arms that can refuse this field are reached
// by different depths, and a refusal that reported the value correctly on one
// arm and as a valid name on the other would be the same defect surviving in
// half the places.
func TestARefusedQueuePolicyNamesTheValueTheCallerSet(t *testing.T) {
	for _, whenFull := range []QueueFullPolicy{QueueReject + 1, 42, 255} {
		for _, depth := range []int{0, 8} {
			t.Run(strconv.Itoa(int(whenFull))+"/depth="+strconv.Itoa(depth), func(t *testing.T) {
				cfg := Config{Writer: WriterConfig{QueueDepth: depth, WhenFull: whenFull}}
				err := cfg.Validate(EngineStriped)
				if err == nil {
					t.Fatalf("Writer.WhenFull of %d was accepted, and this package has two policies",
						whenFull)
				}
				if !strings.Contains(err.Error(), strconv.Itoa(int(whenFull))) {
					t.Errorf("the refusal does not say which value was set: %v", err)
				}
				// The lie the stringer used to tell, in the shape a message
				// tells it. "QueueBlock or QueueReject" is the constants being
				// offered and is not this.
				for _, lie := range []string{"is block", "is reject"} {
					if strings.Contains(err.Error(), lie) {
						t.Errorf("the refusal says the field %q when the caller set %d: %v",
							lie, whenFull, err)
					}
				}
			})
		}
	}
}

// Every option the bake-off has to sweep is refused where the store cannot
// honour it, and the refusal names the field and the engine.
//
// This is the finding this checkpoint shipped once and must not ship again.
// [Config.Writer] was documented, defaulted and validated, and no constructor
// read it: the feature was unreachable by the route its own documentation
// named, and nothing at the field, in the descriptor or in an error said so. A
// field whose behaviour is not built yet has exactly that shape, so each of
// these is refused until the behaviour lands, and each refusal is what the
// agent who lands it deletes.
//
// The field name is asserted because a caller reading the message has to know
// which line to change. The engine is asserted wherever the refusal is about
// the engine, because the same field is honoured on one table and impossible on
// another, and a message that said only "not supported" would leave a caller
// sweeping engines with no idea which of them can take it.
//
// Every constructor is asked as well as [Config.Validate], so that a refusal
// cannot reach one front end and miss another; that is what
// [assertConstructorsPanic] is for.
func TestABakeOffOptionTheStoreCannotHonourIsRefusedAndSaysWhy(t *testing.T) {
	bounded := func(cfg Config) Config {
		cfg.Eviction = EvictionPolicies()[0]
		cfg.MaxEntries = 1 << 10
		return cfg
	}
	for _, c := range []struct {
		name string
		cfg  Config
		// field is the name the caller set and the message has to repeat.
		field string
		// role is the front end to validate in. It is the balanced one wherever
		// the configuration selects a table with no snapshot, because a
		// read-mostly store refuses that pair first and the refusal under test
		// would never be reached.
		role EngineKind
		// namesEngine is whether the refusal is about the engine rather than
		// about the value itself. A name this package has not got is wrong on
		// every table, and a message that named one would be answering a
		// different question.
		namesEngine bool
		// cachesAcceptIt is whether the two cache constructors build a store
		// from this configuration rather than panicking, because they fill in
		// an eviction policy and a bound before validating and the refusal is
		// about the table the configuration selects without them.
		cachesAcceptIt bool
	}{
		{
			"a sweeper strategy with expiry switched off",
			Config{Expiration: ExpirationConfig{Sweeper: "heap", Disabled: true}},
			"Expiration.Sweeper", EngineStriped, false, false,
		},
		{
			"a sweeper strategy this package has not got",
			Config{Expiration: ExpirationConfig{Sweeper: "eventually"}},
			"Expiration.Sweeper", EngineStriped, false, false,
		},
		{"ordered iteration", Config{OrderedScan: true}, "OrderedScan", EngineStriped, true, false},
		{
			"ordered iteration on a table that keeps a snapshot",
			Config{OrderedScan: true, Engine: EngineCOW},
			"OrderedScan", EngineCOW, true, false,
		},
		{
			// The queue is what holds two writes to one key at once, so with no
			// queue there is nothing to merge. Behind a queue it is honoured on
			// every table, which is why only this half is here and why
			// TestEveryPublicConstructorReachesACoalescingWriter is the other.
			"write coalescing with no queue to merge in",
			Config{Writer: WriterConfig{Coalescing: true}},
			"Writer.Coalescing", EngineStriped, false, false,
		},
		{
			"an admission filter outside bounded mode",
			Config{Admission: "tinylfu"},
			"Admission", EngineStriped, true,
			// A cache constructor selects an evicting table and runs the
			// filter, which is the whole point of the option.
			true,
		},
		{
			"an admission filter alongside the policy that never evicts",
			Config{Admission: "tinylfu", Eviction: "reject", MaxEntries: 1 << 10},
			"Admission", EngineStriped, false, false,
		},
		{
			"an admission filter this package has not got",
			bounded(Config{Admission: "clairvoyant"}), "Admission", EngineStriped, false, false,
		},
		{
			"an eviction seed outside bounded mode",
			Config{EvictionSeed: 1},
			"EvictionSeed", EngineStriped, true,
			// A cache constructor selects an evicting table, whose policy and
			// filter are what the seed is for.
			true,
		},
		{
			"an eviction seed on a table that keeps everything",
			Config{EvictionSeed: 1, Engine: EngineCOW},
			"EvictionSeed", EngineCOW, true, false,
		},
		{
			// A bound alone is kept by refusing, so there is still no policy
			// and no filter, and the refusal has to say so rather than let a
			// caller believe the bound was the half they were missing.
			"an eviction seed beside a bound with no policy",
			Config{EvictionSeed: 1, MaxEntries: 1 << 10},
			"EvictionSeed", EngineStriped, true, true,
		},
		{
			"a segment occupancy on a table with no directory",
			Config{MaxShardEntries: 512},
			"MaxShardEntries", EngineStriped, true, false,
		},
		{
			"a segment occupancy larger than a segment may hold",
			Config{Engine: EngineDirSwiss, MaxShardEntries: maxShardEntries + 1},
			"MaxShardEntries", EngineCOW, false, false,
		},
		{
			"a negative segment occupancy",
			Config{Engine: EngineDirMap, MaxShardEntries: -1},
			"MaxShardEntries", EngineCOW, false, false,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := c.cfg.Validate(c.role)
			if err == nil {
				t.Fatalf("as a %s store, %+v was accepted, and nothing here honours it",
					roleName(c.role), c.cfg)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
			}
			if !strings.Contains(err.Error(), c.field) {
				t.Errorf("the refusal does not name %s, so the caller cannot tell which line to "+
					"change: %v", c.field, err)
			}
			if kind := c.cfg.engineKind(c.role); c.namesEngine && !strings.Contains(err.Error(), kind.String()) {
				t.Errorf("the refusal does not name the engine that cannot honour %s, and another "+
					"engine here may be able to: %v", c.field, err)
			}
			assertTheseConstructorsPanic(t, c.cfg, !c.cachesAcceptIt)
		})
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

// The segment occupancy a caller configures reaches the directory, and reaches
// nothing else.
//
// It is the one of the five options that is honoured rather than refused, so it
// is the one that has to be shown arriving. The table is asked to describe
// itself at two occupancies: a directory's collector cost per entry carries the
// per-segment term divided by what a segment holds, so a directory built at a
// different occupancy describes itself differently, and a table with no
// directory describes itself identically whatever this field says.
//
// The sweep is over every registered kind rather than over the two that have a
// directory, because the property is a division between them and a test that
// only asked the two would pass just as well on a build where the field reached
// every table. That is the shape of defect this phase has found five times: a
// claim checked on the one engine somebody had in front of them.
func TestMaxShardEntriesReachesTheDirectoryAndNoOtherTable(t *testing.T) {
	for _, kind := range EngineKinds() {
		if kind == EngineDefault {
			// The default names a different table in each role, so there is no
			// one table here to build. Every table it resolves to is covered
			// under its own kind.
			continue
		}
		t.Run(kind.String(), func(t *testing.T) {
			at := func(n int) engine.Traits {
				cfg := Config{Shards: 2, MaxShardEntries: n}.defaults()
				return newTable(kind, cfg, func(string, engine.Record) {}).Traits()
			}
			changed := at(128) != at(4096)
			if changed != kind.segments() {
				t.Errorf("changing MaxShardEntries changes how the table describes itself: %t, "+
					"and this kind has a directory to size: %t; either the field is reaching a "+
					"table that cannot use it or it is not reaching the one that can",
					changed, kind.segments())
			}
		})
	}
}

// Every occupancy this package accepts is one the directory accepts, and it
// reaches the table as the caller wrote it.
//
// Two packages bound this field and this package's bound is deliberately the
// lower: see [maxShardEntries]. The directory refuses an occupancy past its own
// by panicking, so a bound here that drifted above it would leave
// [Config.Validate] accepting a number and the constructor dying on it, which
// is the one failure a caller can do nothing about. The bound itself is the
// only value where that ordering can be seen, so it is the value this asks
// about, and it asks through the constructor, because the constructor is where
// a caller would meet the panic.
//
// The second half is that the number is not altered on the way down. A
// directory's collector cost per entry carries its per-segment term divided by
// what a segment holds, so a table built at the bound describes itself
// differently from one built at half of it, and could not if either were being
// changed to something else.
//
// It runs at neither store's default configuration, because the bound is not a
// default and no default reaches it: the field is refused for every engine but
// the two with a directory, which is
// TestMaxShardEntriesReachesTheDirectoryAndNoOtherTable above.
func TestEveryOccupancyThisPackageAcceptsIsOneTheDirectoryKeeps(t *testing.T) {
	for _, kind := range []EngineKind{EngineDirSwiss, EngineDirMap} {
		t.Run(kind.String(), func(t *testing.T) {
			cfg := Config{Shards: 1, Engine: kind, MaxShardEntries: maxShardEntries}
			if err := cfg.Validate(EngineCOW); err != nil {
				t.Fatalf("the largest occupancy this package names is refused by its own "+
					"validation: %v", err)
			}
			if p := buildAndClose(t, cfg); p != nil {
				// Fatal, because what follows builds the same table again and
				// would take the whole package down with the same panic.
				t.Fatalf("Validate accepted an occupancy of %d and the constructor then panicked "+
					"on it (%v), so the bound here is above the one the directory keeps and a "+
					"caller has no way to ask for a value that works", maxShardEntries, p)
			}

			at := func(n int) engine.Traits {
				return newTable(kind, Config{Shards: 1, MaxShardEntries: n}.defaults(), nil).Traits()
			}
			if at(maxShardEntries) == at(maxShardEntries/2) {
				t.Errorf("a directory built at %d describes itself exactly as one built at %d does, "+
					"so the number in force is not the caller's", maxShardEntries, maxShardEntries/2)
			}
		})
	}
}

// buildAndClose builds a store through the door a caller would use and returns
// what the constructor panicked with, or nil.
//
// The constructors panic rather than returning an error, so a test about what
// they accept has to catch one, and a test about a bound has to be able to say
// which bound was crossed rather than dying with the message of whichever
// package noticed.
func buildAndClose(t *testing.T, cfg Config) (panicked any) {
	t.Helper()
	defer func() { panicked = recover() }()
	store := NewReadMostly(cfg)
	if err := store.Close(); err != nil {
		t.Errorf("closing a store built from %+v: %v", cfg, err)
	}
	return nil
}

// The strategies a caller may name are the strategies that exist.
//
// [SweeperStrategies] writes the names out rather than building one of each to
// ask them, because it is called from validation and building a timing wheel to
// read a string is a cost per store constructed. This is the other half of that
// bargain: a strategy added to memory/internal/expire and not added here would
// be unreachable from a configuration, and a name here that no strategy answers
// to would be accepted by validation and then fail to build.
func TestSweeperStrategiesAreTheOnesTheExpirePackageHas(t *testing.T) {
	all := expire.NewAll()
	have := make([]string, 0, len(all))
	for _, sweeper := range all {
		have = append(have, sweeper.Name())
	}
	offered := slices.Clone(SweeperStrategies())
	slices.Sort(have)
	slices.Sort(offered)
	if !slices.Equal(have, offered) {
		t.Errorf("the configuration offers %v and the strategies are %v, so a caller can name one "+
			"that does not exist or cannot name one that does", offered, have)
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

// orderedTable is a table that claims to keep its keys in bytewise order.
//
// [EngineRMK] really does keep one now, so this is no longer the only way to
// reach the trait. It stays because the rule the descriptor keeps is about a
// table that orders and a caller who did or did not ask for it, and building
// all four of those combinations out of the one engine that orders would test
// that engine as much as the rule. Putting the claim on a table that has
// nothing else to do with ordering leaves the two halves of the rule as the
// only things that vary.
type orderedTable struct {
	engine.Engine
}

// Traits reports the wrapped table's own traits with the ordering claim added.
func (t orderedTable) Traits() engine.Traits {
	traits := t.Engine.Traits()
	traits.Ordered = true
	return traits
}

// The descriptor claims an ordering when the caller asked for one and the table
// keeps one, and in no other case.
//
// The two halves are separate failures and both have shipped in this package's
// history. A descriptor built from the configuration alone claims an ordering
// from a table that visits keys in hash order, which is a caller sorting
// nothing and believing they need not; that is finding number one from the last
// round, in this file. A descriptor built from the trait alone describes a
// store as having bought an ordering its caller never asked to pay for.
//
// The store is built through [newStore] rather than through a constructor,
// because [Config.Validate] accepts ordered iteration only alongside the one
// engine that keeps an order, and the table under test here is a stand-in that
// is not that engine. That refusal is right and is not the rule being checked,
// so the rule is tested where the refusal cannot reach it.
func TestTheDescriptorClaimsAnOrderOnlyWhenItWasAskedForAndTheTableKeepsIt(t *testing.T) {
	for _, c := range []struct {
		name       string
		tableOrder bool
		asked      bool
		want       bool
	}{
		{"neither", false, false, false},
		{"asked for on a table that cannot", false, true, false},
		{"kept by a table nobody asked", true, false, false},
		{"asked for and kept", true, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			table := newTable(EngineCOW, Config{Shards: 2}.defaults(), nil)
			if c.tableOrder {
				table = orderedTable{table}
			}
			s := newStore(table, Config{OrderedScan: c.asked})
			t.Cleanup(func() { _ = s.Close() })

			d := s.descriptor("read-mostly")
			if got := d.Ordering == iqkvs.Bytewise; got != c.want {
				t.Errorf("the descriptor reports the ordering %v, and this store enumerates in "+
					"bytewise order: %t", d.Ordering, c.want)
			}
			if got := d.Capabilities&iqkvs.CapOrderedScan != 0; got != c.want {
				t.Errorf("the ordered-scan capability is offered: %t, and this store enumerates in "+
					"bytewise order: %t", got, c.want)
			}
			if d.Scan.Ordered != c.want {
				t.Errorf("the scan descriptor reports ordered: %t, and this store enumerates in "+
					"bytewise order: %t", d.Scan.Ordered, c.want)
			}
			if got := d.SupportFor(iqkvs.CapOrderedScan) == iqkvs.Native; got != c.want {
				t.Errorf("the support level for an ordered scan is %v, and this store enumerates "+
					"in bytewise order: %t", d.SupportFor(iqkvs.CapOrderedScan), c.want)
			}
			// The write cost is why ordering is a choice rather than a default,
			// so an ordered store says what it is paying. Nothing branches on a
			// note, which is why the assertion is that one is there and that it
			// is about the order rather than what it says word for word.
			var ordering []string
			for _, note := range d.Notes {
				if strings.Contains(note, "ordered scan") {
					ordering = append(ordering, note)
				}
			}
			if got := len(ordering) > 0; got != c.want {
				t.Errorf("the descriptor carries a note about ordering: %t, and this store "+
					"enumerates in bytewise order: %t; notes are %v", got, c.want, d.Notes)
			}
			if c.want && !strings.Contains(ordering[0], "write") {
				t.Errorf("the note says nothing about what the order costs a write: %q", ordering[0])
			}
		})
	}
}

// A caller who configures none of the bake-off's options gets exactly the store
// they got before the options existed.
//
// Every one of the five defaults to what is already in force, so a zero
// configuration must still validate, must still build through all four
// constructors and must still describe itself as unordered with no note to
// read. An option whose zero value changed behaviour would change it for every
// caller who has never heard of it.
func TestTheZeroConfigurationIsUnchangedByTheOptions(t *testing.T) {
	cfg := Config{}
	for _, role := range []EngineKind{EngineCOW, EngineStriped} {
		if err := cfg.Validate(role); err != nil {
			t.Fatalf("as a %s store, the zero configuration is documented as usable and was refused: %v",
				roleName(role), err)
		}
	}
	for _, c := range constructors(t, cfg) {
		d := c.store.Descriptor()
		if d.Ordering != iqkvs.Unordered || d.Scan.Ordered {
			t.Errorf("%s: an unconfigured store reports the ordering %v and a scan ordered %t",
				c.name, d.Ordering, d.Scan.Ordered)
		}
		if d.Capabilities&iqkvs.CapOrderedScan != 0 {
			t.Errorf("%s: an unconfigured store offers an ordered scan, and the table it is built on keeps none",
				c.name)
		}
		if len(d.Notes) != 0 {
			t.Errorf("%s: an unconfigured store carries notes it did not carry before: %v",
				c.name, d.Notes)
		}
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
			ctx := t.Context()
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
	ctx := t.Context()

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

// The one eviction policy that discards nothing is named by a constant, so this
// is what stops that name going stale.
//
// The constant is what refuses an admission filter alongside it, and a filter
// with no victim to weigh against is a defence a descriptor names and a store
// does not have. If another policy that never discards anything is added, or if
// this one starts discarding, the refusal has to move with it, and nothing else
// would notice.
func TestOnlyTheNamedPolicyNeverDiscardsAnything(t *testing.T) {
	policies := evict.Policies(evict.Config{Capacity: 8})
	byName := make(map[string]evict.Policy, len(policies))
	for _, p := range policies {
		byName[p.Name()] = p
	}
	for _, name := range EvictionPolicies() {
		t.Run(name, func(t *testing.T) {
			p, ok := byName[name]
			if !ok {
				t.Fatalf("%q is one of EvictionPolicies and the evict package does not build it",
					name)
			}
			for i := range 8 {
				p.Insert(uint64(i+1), 1)
			}
			discards := len(p.Evict(1)) > 0
			if discards == (name == bounded.RejectPolicy) {
				t.Errorf("%q discards=%v, and RejectPolicy names %q: an admission filter is "+
					"refused alongside the wrong policy", name, discards, bounded.RejectPolicy)
			}
		})
	}
}

// A caller choosing an admission filter is also choosing a read path that pays
// for it, so the descriptor has to say so.
//
// No field of a descriptor carries a read cost, and this is the one option here
// that has one: the sampling that lets a read count as evidence is a word
// written per read that finds an entry. A caller who is handed a store from
// somewhere else reads the descriptor rather than the source, so a cost that is
// only in the source is a cost they meet in a profile.
func TestTheDescriptorSaysAFilteredStoresReadsPayForTheFilter(t *testing.T) {
	cfg := Config{
		Eviction:   EvictionPolicies()[0],
		Admission:  AdmissionFilters()[0],
		MaxEntries: 1 << 10,
		Shards:     1,
	}
	st := NewBalancedCache(cfg)
	t.Cleanup(func() { _ = st.Close() })

	var said bool
	for _, note := range st.Descriptor().Notes {
		if strings.Contains(note, cfg.Admission) && strings.Contains(note, "read") {
			said = true
		}
	}
	if !said {
		t.Errorf("no note says what a filtered store's reads pay for the filter; notes are %v",
			st.Descriptor().Notes)
	}
	// And a store that named no filter carries no such note, because it pays
	// none of it.
	plain := NewBalancedCache(Config{MaxEntries: 1 << 10, Shards: 1})
	t.Cleanup(func() { _ = plain.Close() })
	for _, note := range plain.Descriptor().Notes {
		if strings.Contains(note, "admission") {
			t.Errorf("a store with no filter is described as having one: %q", note)
		}
	}
}

// Every statistics mode the configuration accepts is given the counters it
// names, and no other value is accepted at all.
//
// [StatsMode.counters] is the one place a mode becomes something a read path
// calls, and both front ends select through it, so this is what says a mode a
// caller can select is a mode the store honours as named, rather than one it
// accepts and quietly reads as off. The counters name their own mode, and the
// names are held to the mode's own string, so a mode wired to the wrong
// counters would be seen here before a bake-off column measured the wrong
// thing under the right name. The values above the last constant are asked as
// well, so that widening the refusal cannot lag adding a mode.
func TestEveryAcceptedStatisticsModeBuildsTheCountersItNames(t *testing.T) {
	for i := range 16 {
		mode := StatsMode(i)
		err := Config{Stats: mode}.ValidateShared()
		if mode > StatsSampled {
			if err == nil {
				t.Errorf("statistics mode %d is accepted and no constant names it", i)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s is refused, and it is one of the modes a caller can select: %v", mode, err)
		}
		if got := (Config{Stats: mode}).counters().Mode(); got != mode.String() {
			t.Errorf("%s builds counters that call themselves %q", mode, got)
		}
	}
}

// accountedStore is what the test below needs from a store built by any of the
// four constructors: a write, a read, its counters and its description.
type accountedStore interface {
	Set(ctx context.Context, key string, value []byte) error
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Stats() iqkvs.Stats
	Descriptor() iqkvs.Descriptor
	Close() error
}

// Each statistics mode a caller can select is honoured, through every public
// constructor, as the mode it named: off reports nothing and says so, exact
// counts every read, sampled reports estimates and says so, and the descriptor
// carries a note saying what a caller reading Stats gets for the two modes
// that count, and no such note for the one that does not.
//
// All four constructors, because the two cache constructors reach the
// descriptor through an amendment of the shared one and the read path through
// a wrapper, and an amendment or a wrapper is exactly where a field goes
// missing. The sampled figures are held to being estimates rather than to a
// value: multiples of the sampling factor, marked as sampled, and not nothing
// over enough reads. The estimator's accuracy is memstats' property and is held
// there.
func TestEveryStatisticsModeIsHonouredThroughEveryConstructor(t *testing.T) {
	const reads = 1 << 14
	ctx := context.Background()
	for _, mode := range []StatsMode{StatsOff, StatsExact, StatsSampled} {
		cfg := Config{Stats: mode}
		stores := []struct {
			name  string
			store accountedStore
		}{
			{"read-mostly", NewReadMostly(cfg)},
			{"balanced", NewBalanced(cfg)},
			{"read-mostly cache", NewReadMostlyCache(cfg)},
			{"balanced cache", NewBalancedCache(cfg)},
		}
		for _, c := range stores {
			t.Run(mode.String()+"/"+c.name, func(t *testing.T) {
				s := c.store
				t.Cleanup(func() { _ = s.Close() })
				if err := s.Set(ctx, "k", []byte("v")); err != nil {
					t.Fatal(err)
				}
				for range reads {
					if _, _, err := s.Get(ctx, "k"); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, err := s.Get(ctx, "absent"); err != nil {
					t.Fatal(err)
				}

				st := s.Stats()
				var accountingNotes int
				for _, note := range s.Descriptor().Notes {
					if strings.Contains(note, "read accounting") {
						accountingNotes++
						if mode == StatsSampled && !strings.Contains(note, "estimate") {
							t.Errorf("the note does not say the figures are estimates: %q", note)
						}
					}
				}

				switch mode {
				case StatsOff:
					if st.ReadAccounting || st.Sampled || st.Gets != 0 || st.Hits != 0 || st.Misses != 0 {
						t.Errorf("a store with statistics off reports accounting %t, sampled %t and %d gets",
							st.ReadAccounting, st.Sampled, st.Gets)
					}
					if accountingNotes != 0 {
						t.Errorf("a store with statistics off describes its accounting: %v", s.Descriptor().Notes)
					}
				case StatsExact:
					if !st.ReadAccounting || st.Sampled {
						t.Errorf("a store with exact statistics reports accounting %t and sampled %t",
							st.ReadAccounting, st.Sampled)
					}
					if st.Gets != reads+1 || st.Hits != reads || st.Misses != 1 {
						t.Errorf("exact counted %d gets, %d hits and %d misses of %d reads and one miss",
							st.Gets, st.Hits, st.Misses, reads)
					}
					if accountingNotes != 1 {
						t.Errorf("a store with exact statistics is described by %v", s.Descriptor().Notes)
					}
				case StatsSampled:
					if !st.ReadAccounting || !st.Sampled {
						t.Errorf("a store with sampled statistics reports accounting %t and sampled %t",
							st.ReadAccounting, st.Sampled)
					}
					if st.Gets == 0 {
						t.Errorf("sampled counted nothing over %d reads", reads)
					}
					if st.Gets%128 != 0 || st.Hits%128 != 0 || st.Misses%128 != 0 {
						t.Errorf("sampled reports %d gets, %d hits and %d misses, which one read in a power of two "+
							"does not produce", st.Gets, st.Hits, st.Misses)
					}
					if ratio := st.HitRatio(); ratio < 0.9 {
						t.Errorf("sampled reports a hit ratio of %v for a store read for one present key", ratio)
					}
					if accountingNotes != 1 {
						t.Errorf("a store with sampled statistics is described by %v", s.Descriptor().Notes)
					}
				default:
					t.Fatalf("mode %s is not one this test knows", mode)
				}
				// The write side is exact whatever the mode.
				if st.Sets != 1 {
					t.Errorf("Sets is %d after one write", st.Sets)
				}
			})
		}
	}
}

// A sampling shift is refused by name, with the range, when it is outside the
// range criterion 11 names, and refused by name, with the mode, when it is
// set beside a mode that never reads it. Both halves of the validation refuse
// it and every constructor panics on it, so no door lets a shift through that
// the counters would then not be built at.
//
// The second refusal is the one this phase keeps needing: a shift beside the
// exact mode is a field the caller set and nothing reads, and a store that
// accepted it would leave the caller believing their reads were sampled one in
// what they asked for while every one of them was counted.
func TestASampleShiftIsRefusedOutsideTheRangeAndBesideTheWrongMode(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  Config
		want []string
	}{
		{
			"below the range",
			Config{Stats: StatsSampled, StatsSampleShift: 6},
			[]string{"StatsSampleShift is 6", "128 to one in 256", "7 or 8"},
		},
		{
			"above the range",
			Config{Stats: StatsSampled, StatsSampleShift: 9},
			[]string{"StatsSampleShift is 9", "7 or 8"},
		},
		{
			"negative",
			Config{Stats: StatsSampled, StatsSampleShift: -1},
			[]string{"StatsSampleShift is -1", "7 or 8"},
		},
		{
			"beside exact",
			Config{Stats: StatsExact, StatsSampleShift: 7},
			[]string{"StatsSampleShift is 7", "Stats is exact", "never reads it"},
		},
		{
			"beside off",
			Config{StatsSampleShift: 8},
			[]string{"StatsSampleShift is 8", "Stats is off", "never reads it"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := c.cfg.ValidateShared()
			if err == nil {
				t.Fatalf("%+v was accepted by the shared half", c.cfg)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
			}
			for _, want := range c.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			for _, role := range []EngineKind{EngineCOW, EngineStriped} {
				if got := c.cfg.Validate(role); got == nil || got.Error() != err.Error() {
					t.Errorf("as a %s store the refusal is %v, and the shared half said %v", role, got, err)
				}
			}
			for _, build := range []struct {
				name string
				fn   func()
			}{
				{"read-mostly", func() { NewReadMostly(c.cfg) }},
				{"balanced", func() { NewBalanced(c.cfg) }},
				{"read-mostly cache", func() { NewReadMostlyCache(c.cfg) }},
				{"balanced cache", func() { NewBalancedCache(c.cfg) }},
			} {
				func() {
					defer func() {
						if recover() == nil {
							t.Errorf("%s built a store from a configuration the validation refuses", build.name)
						}
					}()
					build.fn()
				}()
			}
		})
	}

	// Every shift the package lists is accepted beside the mode that reads it,
	// and the list is the range the criterion names, in order, so that
	// the sweep which asks for it gets both ends and nothing else.
	if got := StatsSampleShifts(); !slices.Equal(got, []int{7, 8}) {
		t.Errorf("StatsSampleShifts is %v, and criterion 11 names one read in 128 to one in 256", got)
	}
	for _, shift := range StatsSampleShifts() {
		if err := (Config{Stats: StatsSampled, StatsSampleShift: shift}).ValidateShared(); err != nil {
			t.Errorf("a shift of %d is one the package lists and was refused: %v", shift, err)
		}
	}
}

// The sampling shift a caller sets is the factor the store counts at, through
// every public constructor, and the descriptor's note names that factor rather
// than the default; zero is the default and names the default's factor.
//
// The note is what makes this deterministic: it is built from the factor the
// counters were actually given, so a store that ignored the field would
// describe itself at the default whatever was asked. The figures are held to
// being multiples of the factor asked for, each figure on its own, because a
// conjunction of three such checks passed figures that were multiples of
// nothing. The estimator's accuracy is memstats' property and is held there.
func TestTheSampleShiftIsHonouredThroughEveryConstructor(t *testing.T) {
	const reads = 1 << 14
	ctx := context.Background()
	for _, c := range []struct {
		shift  int
		factor uint64
	}{
		{0, 128},
		{7, 128},
		{8, 256},
	} {
		cfg := Config{Stats: StatsSampled, StatsSampleShift: c.shift}
		stores := []struct {
			name  string
			store accountedStore
		}{
			{"read-mostly", NewReadMostly(cfg)},
			{"balanced", NewBalanced(cfg)},
			{"read-mostly cache", NewReadMostlyCache(cfg)},
			{"balanced cache", NewBalancedCache(cfg)},
		}
		for _, sc := range stores {
			t.Run("shift="+strconv.Itoa(c.shift)+"/"+sc.name, func(t *testing.T) {
				s := sc.store
				t.Cleanup(func() { _ = s.Close() })
				if err := s.Set(ctx, "k", []byte("v")); err != nil {
					t.Fatal(err)
				}
				for range reads {
					if _, _, err := s.Get(ctx, "k"); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, err := s.Get(ctx, "absent"); err != nil {
					t.Fatal(err)
				}

				st := s.Stats()
				if !st.ReadAccounting || !st.Sampled {
					t.Fatalf("a sampled store reports accounting %t and sampled %t", st.ReadAccounting, st.Sampled)
				}
				if st.Gets == 0 {
					t.Errorf("sampled counted nothing over %d reads", reads)
				}
				for _, f := range []struct {
					name string
					got  uint64
				}{
					{"Gets", st.Gets}, {"Hits", st.Hits}, {"Misses", st.Misses},
				} {
					if f.got%c.factor != 0 {
						t.Errorf("%s is %d, which is not a multiple of the %d that a shift of %d selects",
							f.name, f.got, c.factor, c.shift)
					}
				}

				want := "one read in " + strconv.FormatUint(c.factor, 10) + " is counted"
				var noted bool
				for _, note := range s.Descriptor().Notes {
					if !strings.Contains(note, "read accounting is sampled") {
						continue
					}
					noted = true
					if !strings.Contains(note, want) {
						t.Errorf("a store built at a shift of %d describes its sampling as %q, and it should say %q",
							c.shift, note, want)
					}
				}
				if !noted {
					t.Errorf("a sampled store carries no note about its sampling: %v", s.Descriptor().Notes)
				}
			})
		}
	}
}

// ratioStore is what the test below needs: the writes the ratio is taken
// against, a read, and the counters.
type ratioStore interface {
	accountedStore
	Delete(ctx context.Context, key string) error
}

// Stats reports the read-write ratio against the writes it reports, through
// every public constructor.
//
// The snapshot takes the ratio from the write counters it finds in the
// destination, so [store.Stats] has to fill them in before it asks; see
// [memstats.Counters.Snapshot]. That order was promised in a comment and held
// by nothing above memstats: filling the writes in after the snapshot passed
// every test, because no test read the ratio. Six reads over three writes is
// two, exactly, in the mode that counts every read, and a store that counts
// nothing reports no ratio however many writes it has made.
func TestStatsTakesTheReadWriteRatioAgainstTheWrites(t *testing.T) {
	ctx := context.Background()
	cfg := Config{Stats: StatsExact}
	for _, sc := range []struct {
		name  string
		store ratioStore
	}{
		{"read-mostly", NewReadMostly(cfg)},
		{"balanced", NewBalanced(cfg)},
		{"read-mostly cache", NewReadMostlyCache(cfg)},
		{"balanced cache", NewBalancedCache(cfg)},
	} {
		t.Run(sc.name, func(t *testing.T) {
			s := sc.store
			t.Cleanup(func() { _ = s.Close() })
			for _, key := range []string{"a", "b"} {
				if err := s.Set(ctx, key, []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Delete(ctx, "a"); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				if _, _, err := s.Get(ctx, "b"); err != nil {
					t.Fatal(err)
				}
				if _, _, err := s.Get(ctx, "absent"); err != nil {
					t.Fatal(err)
				}
			}

			st := s.Stats()
			if st.Sets != 2 || st.Deletes != 1 || st.Gets != 6 {
				t.Fatalf("Stats reports %d sets, %d deletes and %d gets after two sets, one delete and six reads",
					st.Sets, st.Deletes, st.Gets)
			}
			if st.ObservedReadWriteRatio != 2 {
				t.Errorf("ObservedReadWriteRatio is %v after six reads over three writes, want 2: the snapshot "+
					"took the ratio against writes the store had not filled in yet", st.ObservedReadWriteRatio)
			}
		})
	}

	off := NewReadMostly(Config{})
	t.Cleanup(func() { _ = off.Close() })
	if err := off.Set(ctx, "a", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := off.Get(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if st := off.Stats(); st.ObservedReadWriteRatio != 0 || st.Sets != 1 {
		t.Errorf("a store that counts no reads reports a ratio of %v over %d writes", st.ObservedReadWriteRatio, st.Sets)
	}
}

// Two bounded stores built with one seed, one hasher and one bound, and given
// one trace, make the same choices and report the same figures, on every
// policy and with and without the admission filter, through every constructor
// that builds a bounded store.
//
// The defect this closes: memory/internal/bounded's Config carried a
// PolicySeed and [Config] exposed nothing that reached it, so every bounded
// store was built with a seed of zero, under which the sampled policies and
// the filter's sketch drew their seeds from the runtime's generator at
// construction. Repeated runs of one trace at one size then gave a different
// hit ratio each time, and a decision cannot rest on a draw; the
// design's benchmark rules say seeds are fixed and printed.
//
// Which cells can fail is worth being clear about. The two sampled policies
// and the filter are the parts of bounded mode that draw a number, so those
// are the cells that fail when the seed does not reach the table: the two
// stores then draw seeds of their own and part company. The policies that
// never draw make the same choices whatever the seed holds, so their cells
// cannot fail that way; they are here because the field has to be accepted on
// every policy, so that a sweep can set it once across the column, and because
// a seed routed to the policies and not to the filter would pass every
// unfiltered cell and fail the filtered ones.
//
// The trace is a read-through workload, which is what a cache is measured on:
// a skewed draw over more keys than the bound holds, with every miss written
// back. Its generator is seeded and so is the hasher, because the property is
// that the seed accounts for everything the store draws, and the two things it
// does not account for have to be held still to see that. The shard count is
// small so that each shard sees far more keys than its sketch has counters,
// which is what makes the sketch's seed decide something: on a sketch with a
// counter to spare for every key no two keys collide whatever the rows are
// hashed under, and a filtered cell would then pass with the seed reaching
// nothing.
func TestTwoStoresBuiltWithOneSeedGiveOneHitCountOnOneTrace(t *testing.T) {
	const (
		keys   = 8192
		bound  = 512
		shards = 2
		ops    = 20000
		seed   = 0x5eed
	)
	trace := seededReadThroughTrace(keys, ops)

	doors := []struct {
		name  string
		build func(Config) replayableStore
	}{
		{"NewReadMostlyCache", func(c Config) replayableStore { return NewReadMostlyCache(c) }},
		{"NewBalancedCache", func(c Config) replayableStore { return NewBalancedCache(c) }},
		{"NewBalanced", func(c Config) replayableStore { return NewBalanced(c) }},
	}
	for _, policy := range EvictionPolicies() {
		for _, filter := range append([]string{""}, AdmissionFilters()...) {
			if filter != "" && policy == bounded.RejectPolicy {
				// Refused by Validate: the policy never gives a slot up, so
				// there is no victim for a filter to weigh a candidate against.
				continue
			}
			filterName := filter
			if filterName == "" {
				filterName = "unfiltered"
			}
			for _, door := range doors {
				t.Run(policy+"/"+filterName+"/"+door.name, func(t *testing.T) {
					cfg := Config{
						Eviction: policy, Admission: filter, MaxEntries: bound, Shards: shards,
						EvictionSeed: seed, Hasher: hash.NewIQHashSeeded(seed),
					}
					first := replayReadThrough(t, door.build(cfg), trace)
					second := replayReadThrough(t, door.build(cfg), trace)
					if first != second {
						t.Errorf("two stores built from one configuration under one seed replayed one "+
							"trace and reported %+v and %+v, so the seed does not account for what "+
							"this store draws", first, second)
					}
				})
			}
		}
	}
}

// replayableStore is the part of a bounded store a trace replay needs, which
// the three constructors that build one return under three types.
type replayableStore interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Set(ctx context.Context, key string, value []byte) error
	Stats() iqkvs.Stats
	Close() error
}

// traceFigures is what a replay reports. Everything a bounded store decides by
// drawing a number moves at least one of these, so two replays that agree on
// all four made the same choices.
type traceFigures struct {
	hits, evicted, rejected, notAdmitted uint64
}

// seededReadThroughTrace returns a key sequence drawn from a seeded skewed
// distribution, so that every call returns the same sequence.
func seededReadThroughTrace(keys, ops int) []string {
	r := rand.New(rand.NewPCG(0x7ace, 0x7ace))
	z := rand.NewZipf(r, 1.05, 1, uint64(keys-1))
	names := make([]string, keys)
	for i := range names {
		names[i] = "key-" + strconv.Itoa(i)
	}
	trace := make([]string, ops)
	for i := range trace {
		trace[i] = names[z.Uint64()]
	}
	return trace
}

// replayReadThrough runs a read-through trace over a store from one goroutine,
// writing back every miss, and reports the figures. It closes the store, so
// that a replay is the whole of the store's life.
func replayReadThrough(t *testing.T, s replayableStore, trace []string) traceFigures {
	t.Helper()
	defer func() { _ = s.Close() }()
	ctx := context.Background()
	value := []byte("v")
	var hits uint64
	for _, key := range trace {
		_, found, err := s.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if found {
			hits++
			continue
		}
		// A capacity refusal is the reject policy or the filter doing its
		// job, and it is counted below rather than failed here.
		if err := s.Set(ctx, key, value); err != nil && !errors.Is(err, iqkvs.ErrCapacity) {
			t.Fatal(err)
		}
	}
	st := s.Stats()
	return traceFigures{hits: hits, evicted: st.Evicted, rejected: st.Rejected, notAdmitted: st.NotAdmitted}
}

// A seed set on a store where nothing evicts is refused by name, and one set on
// a bounded store is accepted whatever the policy.
//
// The refusal is the rule every other bake-off option is under: a field a
// caller set that the store never reads is a belief about the store nothing
// corrects, and a store that keeps every entry builds no policy and no filter
// for a seed to reach. A bound on its own is not bounded mode, because a bound
// with no policy is kept by refusing writes, so that pair is refused too; and
// an explicit engine that never discards an entry is refused whatever else is
// set beside it. The message names the field, so the caller knows which line
// to change, names the engine, so they can see it is the table and not the
// value that is wrong, and names what selects bounded mode, so they know what
// to change it to.
//
// The acceptance half is what stops the rule being kept by refusing the field
// everywhere: every policy, with and without the filter, at any non-zero seed,
// through the door that names a policy and through the two that select bounded
// mode by being asked for.
func TestAnEvictionSeedIsRefusedWhereNothingEvictsAndAcceptedWhereSomethingDoes(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  Config
	}{
		{"nothing but the seed", Config{EvictionSeed: 1}},
		{"a bound with no policy", Config{EvictionSeed: 1, MaxEntries: 1 << 10}},
		{"an engine that keeps everything", Config{EvictionSeed: 1, Engine: EngineCOW}},
		{"the largest seed there is", Config{EvictionSeed: math.MaxUint64}},
	} {
		for _, role := range []EngineKind{EngineCOW, EngineStriped} {
			t.Run(c.name+"/"+roleName(role), func(t *testing.T) {
				err := c.cfg.Validate(role)
				if err == nil {
					t.Fatalf("%+v was accepted as a %s store, and nothing in it evicts", c.cfg, roleName(role))
				}
				if !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
				}
				for _, want := range []string{
					"EvictionSeed", c.cfg.engineKind(role).String(), "Eviction and MaxEntries",
				} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("the refusal does not say %q, so the caller is not told what to "+
							"change: %v", want, err)
					}
				}
			})
		}
		// The cache constructors fill in a policy and a bound before they
		// validate, so they accept the seed unless the engine was named
		// outright and never evicts.
		assertTheseConstructorsPanic(t, c.cfg, c.cfg.Engine != EngineDefault)
	}

	seeded := Config{EvictionSeed: 1}
	for _, c := range []struct {
		name  string
		store interface {
			Descriptor() iqkvs.Descriptor
			Close() error
		}
	}{
		{"NewReadMostlyCache", NewReadMostlyCache(seeded)},
		{"NewBalancedCache", NewBalancedCache(seeded)},
	} {
		if d := c.store.Descriptor(); d.Retention != iqkvs.MayEvict {
			t.Errorf("%s accepted the seed alone and built a store that reports %v, which has "+
				"nothing for it to seed", c.name, d.Retention)
		}
		_ = c.store.Close()
	}

	for _, policy := range EvictionPolicies() {
		for _, filter := range append([]string{""}, AdmissionFilters()...) {
			if filter != "" && policy == bounded.RejectPolicy {
				continue
			}
			for _, seed := range []uint64{1, math.MaxUint64} {
				cfg := Config{Eviction: policy, Admission: filter, MaxEntries: 1 << 10, EvictionSeed: seed}
				if err := cfg.Validate(EngineStriped); err != nil {
					t.Errorf("the seed was refused beside %q with filter %q, and that store builds "+
						"the policy and the filter it seeds: %v", policy, filter, err)
				}
				explicit := cfg
				explicit.Engine = EngineBounded
				if err := explicit.Validate(EngineStriped); err != nil {
					t.Errorf("the seed was refused beside %q with filter %q on the evicting engine "+
						"named outright: %v", policy, filter, err)
				}
			}
		}
	}
}
