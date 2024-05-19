package memory

import (
	"bytes"
	"context"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/evict"
	"github.com/iqhive/iqkvs/memory/internal/expire"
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
		{"queue depth", Config{Writer: WriterConfig{QueueDepth: -1}}, false},
		{"queue policy out of range", Config{Writer: WriterConfig{QueueDepth: 1, WhenFull: QueueReject + 1}}, false},
		{"queue policy without a queue", Config{Writer: WriterConfig{WhenFull: QueueReject}}, false},
		{"unknown eviction policy", Config{Eviction: "no such policy", MaxEntries: 1}, false},
		{"eviction without a bound", Config{Eviction: "lru"}, false},
		{"eviction on a table that keeps everything", Config{Eviction: "lru", MaxEntries: 1, Engine: EngineCOW}, false},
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
	}
	if err := usable.ValidateShared(); err != nil {
		t.Errorf("a configuration of nothing but honoured fields was refused by the shared half: %v", err)
	}
	// And a byte store's own fields do not make the shared half refuse, whatever
	// they say, because it is not the half that knows what they mean.
	bytesOnly := Config{
		MaxValueBytes: math.MaxInt, WatchBuffer: -1, CheckContext: &on,
		Writer: WriterConfig{QueueDepth: -1}, Eviction: "no such policy",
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
			map[string]string{"off": StatsOff.String(), "exact": StatsExact.String()},
			map[int]string{
				int(StatsExact) + 1: StatsMode(StatsExact + 1).String(),
				42:                  StatsMode(42).String(),
				255:                 StatsMode(255).String(),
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
