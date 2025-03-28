package generic_test

import (
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
	"hash/maphash"
	"iter"
	"math"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A field a caller set and the store never read is a belief about the store
// that nothing will correct. Each of these is refused, and the message names
// the field, so that the correction is the caller's next line rather than their
// next afternoon.
func TestConfigRefusesFieldsItCannotHonour(t *testing.T) {
	on := true
	cases := []struct {
		name string
		cfg  memory.Config
		want string
	}{
		{"a byte hasher", memory.Config{Hasher: hash.NewXXH3()}, "Hasher"},
		{"max key bytes", memory.Config{MaxKeyBytes: 64}, "MaxKeyBytes"},
		{"max value bytes", memory.Config{MaxValueBytes: 64}, "MaxValueBytes"},
		{"eviction", memory.Config{Eviction: "lru", MaxEntries: 10}, "Eviction"},
		{"writer", memory.Config{Writer: memory.WriterConfig{QueueDepth: 8}}, "Writer.QueueDepth"},
		{"writer policy", memory.Config{Writer: memory.WriterConfig{WhenFull: memory.QueueReject}}, "Writer.WhenFull"},
		{"context checking", memory.Config{CheckContext: &on}, "CheckContext"},
		{"watch buffer", memory.Config{WatchBuffer: 16}, "WatchBuffer"},
		{"an eviction seed", memory.Config{EvictionSeed: 1}, "EvictionSeed"},
		{"a byte table", memory.Config{Engine: memory.EngineHAMT}, "hamt"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := generic.Config[int]{Memory: c.cfg}
			err := cfg.Validate(memory.EngineCOW)
			if err == nil {
				t.Fatalf("%s was accepted by a store that cannot honour it", c.want)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("the refusal does not name %q: %v", c.want, err)
			}
			// And the constructor refuses the same configuration, loudly.
			assertPanics(t, func() { generic.NewReadMostly[string, int](cfg) })
		})
	}
}

// The engine kind each store does accept is its own, so that a bake-off
// configuration naming it explicitly works rather than being refused on a
// technicality.
func TestConfigAcceptsItsOwnEngineKind(t *testing.T) {
	rm := generic.Config[int]{Memory: memory.Config{Engine: memory.EngineCOW}}
	if err := rm.Validate(memory.EngineCOW); err != nil {
		t.Errorf("a read-mostly store refused its own structure: %v", err)
	}
	if err := rm.Validate(memory.EngineStriped); err == nil {
		t.Error("a balanced store accepted the copy-on-write structure, which it does not build")
	}

	bal := generic.Config[int]{Memory: memory.Config{Engine: memory.EngineStriped}}
	if err := bal.Validate(memory.EngineStriped); err != nil {
		t.Errorf("a balanced store refused its own structure: %v", err)
	}
}

// The zero configuration has to work, or every example in the documentation is
// a lie.
func TestZeroConfigIsUsable(t *testing.T) {
	if err := (generic.Config[int]{}).Validate(memory.EngineCOW); err != nil {
		t.Fatalf("the zero configuration was refused: %v", err)
	}
	s := generic.NewReadMostly[string, int](generic.Config[int]{})
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Set("k", 1); err != nil {
		t.Fatal(err)
	}
	if got, ok := s.Get("k"); !ok || got != 1 {
		t.Errorf("Get returned (%v, %v)", got, ok)
	}
}

// A configuration the parent package refuses must be refused here too, or the
// two stores disagree about what a configuration means.
func TestConfigStillEnforcesTheEngineRules(t *testing.T) {
	cfg := generic.Config[int]{Memory: memory.Config{Shards: -1}}
	if err := cfg.Validate(memory.EngineCOW); err == nil {
		t.Error("a negative shard count was accepted")
	}
}

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Error("the constructor accepted a configuration it cannot honour")
		}
	}()
	fn()
}

// refusalCases returns configurations this store cannot honour, each paired
// with the fields it sets.
//
// They are collected in one place because the properties below are about all of
// them at once rather than about any one of them: what a refusal may say, and
// what it may ask the caller to do next. A case added here is asked both
// questions without either test being touched.
//
// forEngine is needed because which engine kinds this store refuses depends on
// which store it is, and the engine field is where the worst of these refusals
// used to come from.
func refusalCases(forEngine memory.EngineKind) []struct {
	name string
	cfg  memory.Config
	// set names the fields the case configures, from the list of fields this
	// store refuses. A refusal may name these and no others.
	set []string
} {
	on := true
	type refusal = struct {
		name string
		cfg  memory.Config
		set  []string
	}
	cases := []refusal{
		{"a published byte hash", memory.Config{Hasher: hash.NewXXH3()}, []string{"Hasher"}},
		{"the other published byte hash", memory.Config{Hasher: hash.NewWyHash()}, []string{"Hasher"}},
		{"a hasher of the caller's own", memory.Config{Hasher: byteHasher{}}, []string{"Hasher"}},
		{"a maphash with no seed", memory.Config{Hasher: hash.Maphash{}}, []string{"Hasher"}},
		{"a short key limit", memory.Config{MaxKeyBytes: 64}, []string{"MaxKeyBytes"}},
		{"a key limit no image could name", memory.Config{MaxKeyBytes: 1 << 30}, []string{"MaxKeyBytes"}},
		{"a short value limit", memory.Config{MaxValueBytes: 64}, []string{"MaxValueBytes"}},
		{"a value limit no image could name", memory.Config{MaxValueBytes: 1 << 30}, []string{"MaxValueBytes"}},
		{"the largest value limit there is", memory.Config{MaxValueBytes: math.MaxInt}, []string{"MaxValueBytes"}},
		{"a policy with a bound", memory.Config{Eviction: "lru", MaxEntries: 10}, []string{"Eviction"}},
		{"a policy without a bound", memory.Config{Eviction: "lru"}, []string{"Eviction"}},
		{"a writer queue", memory.Config{Writer: memory.WriterConfig{QueueDepth: 8}}, []string{"Writer"}},
		{"a queue policy", memory.Config{Writer: memory.WriterConfig{WhenFull: memory.QueueReject}}, []string{"Writer"}},
		{"coalescing", memory.Config{Writer: memory.WriterConfig{Coalescing: true}}, []string{"Writer"}},
		{"context checking", memory.Config{CheckContext: &on}, []string{"CheckContext"}},
		{"a watch buffer", memory.Config{WatchBuffer: 16}, []string{"WatchBuffer"}},
		{"an admission filter", memory.Config{Admission: "tinylfu"}, []string{"Admission"}},
		{"an eviction seed", memory.Config{EvictionSeed: 1}, []string{"EvictionSeed"}},
		{
			"an eviction seed with the policy and the bound it would seed",
			memory.Config{EvictionSeed: 1, Eviction: "lru", MaxEntries: 10},
			[]string{"EvictionSeed", "Eviction"},
		},
		{"a segment occupancy", memory.Config{MaxShardEntries: 4096}, []string{"MaxShardEntries"}},
		{
			"a segment occupancy on one shard",
			memory.Config{MaxShardEntries: 4096, Shards: 1},
			[]string{"MaxShardEntries", "Shards"},
		},
		{"ordered iteration", memory.Config{OrderedScan: true}, []string{"OrderedScan"}},
		{"a sweeper nothing here has", memory.Config{
			Expiration: memory.ExpirationConfig{Sweeper: "not-a-strategy"},
		}, []string{"Expiration"}},
		{"a sweeper with nothing to reclaim", memory.Config{
			Expiration: memory.ExpirationConfig{Sweeper: "heap", Disabled: true},
		}, []string{"Expiration"}},
	}
	// Every kind that is not this store's own, because the engine field is what
	// the byte store answers for in the most detail and this store builds one
	// structure per front end.
	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineDefault || kind == forEngine {
			continue
		}
		cases = append(cases, refusal{
			"engine " + kind.String(),
			memory.Config{Engine: kind},
			[]string{"Engine"},
		})
		// The same kind with what the byte store's refusal used to demand next
		// already supplied, which is the second step of the loop this store was
		// being sent round.
		cases = append(cases, refusal{
			"engine " + kind.String() + " with a policy and a bound",
			memory.Config{Engine: kind, Eviction: "lru", MaxEntries: 10},
			[]string{"Engine", "Eviction"},
		})
	}
	return cases
}

// A refusal handed to a caller of this package describes this package's store.
//
// This is the property four rounds of review kept breaking, and it broke in one
// direction every time. [memory.Config] is shared with the byte store, and a
// check written against the byte store's own facts and then asked of every
// caller of that type tells a generic caller about a store nobody is building.
// On the tree this test was written against, generic.Config[int]{Memory:
// memory.Config{MaxValueBytes: 1 << 30}} was refused with "this store's
// contents can be written out as an image", and there is no SaveImage, no
// LoadImage and no image capability anywhere in this package. The same field at
// sixty-four bytes still got this package's own correct message, so the false
// refusal had jumped in front of a true one.
//
// The property is stated as a rule about where a refusal may come from, rather
// than as a list of messages, because a list of messages is the thing that has
// to be edited every round and was. Either the refusal is this package's own,
// or it is the shared half of the byte store's configuration saying that a
// value in a field this store honours is wrong whatever is built from it, which
// is a negative count or a statistics mode naming neither constant. There is no
// third source, and a check that grows into one fails here on the day it is
// added rather than on the day somebody reads the message.
func TestARefusalDescribesTheStoreThisPackageBuilds(t *testing.T) {
	for _, forEngine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, c := range refusalCases(forEngine) {
			t.Run(forEngine.String()+"/"+c.name, func(t *testing.T) {
				err := generic.Config[int]{Memory: c.cfg}.Validate(forEngine)
				if err == nil {
					t.Fatalf("%+v was accepted by a store that cannot honour it", c.cfg)
				}
				if !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
				}

				var opErr *iqkvs.OpError
				if !errors.As(err, &opErr) {
					t.Fatalf("the refusal is not an *iqkvs.OpError, so a caller cannot tell where it came "+
						"from: %v", err)
				}
				switch opErr.Driver {
				case "memory/generic":
					// This package's own words about its own store.
				case "memory":
					// The shared half. What it knows without being told what is
					// being built is that a count is negative or a statistics
					// mode names neither constant, and nothing here sets either.
					t.Errorf("a store of bytes answered for a store of a K and a V, which is the defect "+
						"this test exists for: %v", err)
				default:
					t.Errorf("the refusal came from the %q driver, which builds neither store: %v",
						opErr.Driver, err)
				}

				// And whatever it came from, it must not describe machinery
				// this store has not got. These are the phrases the byte
				// store's door emits about its image, its evicting table and
				// its tables' traits, none of which exists here.
				for _, absent := range []string{"image", "SaveImage", "discards entries", "snapshot of itself"} {
					if strings.Contains(err.Error(), absent) {
						t.Errorf("the refusal describes %q, which this store has not got: %v", absent, err)
					}
				}
			})
		}
	}
}

// A refusal asks the caller to change a field they set, and never to set one
// this store would refuse in turn.
//
// The byte store's door answered an engine this store never builds by demanding
// an eviction policy, and this store refuses an eviction policy because it
// selects a byte table, so a caller who did as they were told was refused for
// doing it. A loop like that is worse than a bare refusal: the caller believes
// each step and has no way to see that the two answers come from different
// stores.
//
// What is checked is the shape rather than the words. A refusal of a
// configuration may name the fields that configuration sets, and may not name
// any other field this store refuses, because naming one is either an
// instruction to set it or a claim about a field the caller left alone. Fields
// this store honours are not on the list: a refusal is free to explain itself
// in terms of MaxEntries, which means here what it means anywhere, and Hasher
// is off it for the same reason now that a store here honours two hashers.
func TestARefusalNeverAsksForAFieldThisStoreWouldRefuse(t *testing.T) {
	refused := []string{
		"MaxKeyBytes", "MaxValueBytes", "Eviction", "Admission", "EvictionSeed", "MaxShardEntries",
		"OrderedScan", "Writer", "CheckContext", "WatchBuffer", "Engine",
	}
	for _, forEngine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, c := range refusalCases(forEngine) {
			t.Run(forEngine.String()+"/"+c.name, func(t *testing.T) {
				err := generic.Config[int]{Memory: c.cfg}.Validate(forEngine)
				if err == nil {
					t.Fatalf("%+v was accepted by a store that cannot honour it", c.cfg)
				}
				for _, field := range refused {
					if slices.Contains(c.set, field) || !namesField(err.Error(), field) {
						continue
					}
					t.Errorf("the refusal names %s, which this configuration does not set and which this "+
						"store refuses, so the caller is being sent somewhere they cannot go: %v",
						field, err)
				}
				// The field the caller did set is named, so that the
				// correction is their next line rather than their next
				// afternoon.
				named := false
				for _, field := range c.set {
					named = named || strings.Contains(err.Error(), field)
				}
				if !named {
					t.Errorf("the refusal names none of %v, so it does not say what to change: %v", c.set, err)
				}
			})
		}
	}
}

// namesField reports whether a refusal names field as a field of its own,
// rather than as the start or the end of a longer name.
//
// A substring match read "EvictionSeed" as naming Eviction, which a refusal of
// the seed does not do: the caller who set the seed had left Eviction alone,
// and the test above would have sent them there. Field names are identifiers,
// so a name is its own field when neither neighbour could continue it.
func namesField(msg, field string) bool {
	for start := 0; start < len(msg); {
		i := strings.Index(msg[start:], field)
		if i < 0 {
			return false
		}
		begin, end := start+i, start+i+len(field)
		if (begin == 0 || !identChar(msg[begin-1])) && (end == len(msg) || !identChar(msg[end])) {
			return true
		}
		start = begin + 1
	}
	return false
}

// identChar reports whether c can continue a Go identifier.
func identChar(c byte) bool {
	return c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// The fields this store does honour are still checked, which is what the shared
// half of [memory.Config] is called for.
//
// This store validates its own fields first and then asks that half, rather
// than asking the byte store's door, and the way to get this wrong in the other
// direction is to stop asking anything: every configuration would then be
// accepted and a negative shard count would reach the constructor. The values
// here are the ones the byte store refuses for the same reason, because a field
// that means the same thing to both stores has to be refused by both or the two
// disagree about what a configuration means.
func TestTheFieldsThisStoreHonoursAreStillChecked(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  memory.Config
	}{
		{"expected entries", memory.Config{ExpectedEntries: -1}},
		{"shards", memory.Config{Shards: -1}},
		{"max entries", memory.Config{MaxEntries: -1}},
		{"sweep interval", memory.Config{Expiration: memory.ExpirationConfig{SweepInterval: -1}}},
		{"sweep budget", memory.Config{Expiration: memory.ExpirationConfig{SweepBudget: -1}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := generic.Config[int]{Memory: c.cfg}
			err := cfg.Validate(memory.EngineCOW)
			if err == nil {
				t.Fatalf("%+v was accepted, and it is a number no store can use", c.cfg)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
			}
			assertPanics(t, func() { generic.NewReadMostly[string, int](cfg) })
		})
	}

	// The same fields at values this store would really be given, which is what
	// stops the check above being kept by refusing everything.
	usable := generic.Config[int]{Memory: memory.Config{
		ExpectedEntries: 1 << 10,
		Shards:          8,
		MaxEntries:      1 << 20,
		Expiration: memory.ExpirationConfig{
			SweepInterval: time.Second, SweepBudget: 8, Sweeper: "lazy",
		},
		Stats: memory.StatsSampled, StatsSampleShift: 8,
		Name: "honoured",
	}}
	for _, forEngine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		if err := usable.Validate(forEngine); err != nil {
			t.Errorf("a configuration of nothing but honoured fields was refused as a %s store: %v",
				forEngine, err)
		}
	}
}

// A refusal of a queue policy this store has no queue for names the value the
// caller set.
//
// The defect: this refusal formats the caller's field through
// [memory.QueueFullPolicy.String], and that stringer answered "block" for every
// value that was not [memory.QueueReject]. So generic.NewBalanced with WhenFull
// set to forty-two panicked with a message saying Writer.WhenFull is block. The
// caller had set forty-two, the field was named correctly, and the value beside
// it was the one value that would have been fine, which sends a caller looking
// at everything except the line they got wrong.
//
// Both doors are asked, because a caller reaches this either by calling
// Validate or by handing the configuration to a constructor, and it was the
// constructor's panic that the defect was reported through. The panic's text is
// read rather than only its existence, since the message is the whole finding.
func TestARefusedQueuePolicyNamesTheValueTheCallerSet(t *testing.T) {
	for _, whenFull := range []memory.QueueFullPolicy{memory.QueueReject, memory.QueueReject + 1, 42, 255} {
		t.Run(strconv.Itoa(int(whenFull)), func(t *testing.T) {
			cfg := generic.Config[int]{Memory: memory.Config{
				Writer: memory.WriterConfig{WhenFull: whenFull},
			}}
			err := cfg.Validate(memory.EngineStriped)
			if err == nil {
				t.Fatalf("Writer.WhenFull of %d was accepted by a store with no queue", whenFull)
			}

			// The value the caller set, whether or not this package has a
			// constant for it. A policy out of range is still the thing they
			// wrote, and a message that renames it to a valid policy describes
			// a configuration nobody has.
			named := strconv.Itoa(int(whenFull))
			if whenFull == memory.QueueReject {
				named = "reject"
			}
			for _, read := range []string{err.Error(), constructorPanic(t, cfg)} {
				if !strings.Contains(read, "Writer.WhenFull") {
					t.Errorf("the refusal does not name the field: %s", read)
				}
				if !strings.Contains(read, named) {
					t.Errorf("the refusal does not say the caller set %d: %s", whenFull, read)
				}
				if strings.Contains(read, "is block") {
					t.Errorf("the refusal says the field is block, which is the value that would have "+
						"been accepted, and the caller set %d: %s", whenFull, read)
				}
			}
		})
	}
}

// constructorPanic returns what a constructor panicked with, so that a test can
// read the message a caller reads rather than only see that there was one.
func constructorPanic(t *testing.T, cfg generic.Config[int]) (msg string) {
	t.Helper()
	defer func() {
		p := recover()
		if p == nil {
			t.Error("the constructor accepted a configuration Validate refuses")
			return
		}
		msg, _ = p.(string)
		if msg == "" {
			t.Errorf("the constructor panicked with %v, which a caller cannot read as a message", p)
		}
	}()
	_ = generic.NewBalanced[string, int](cfg)
	return ""
}

// fieldRule is one field of [memory.Config] and this store's decision about it.
type fieldRule struct {
	// field is the name in [memory.Config]. It is checked against the struct by
	// reflection, so a rule cannot outlive the field it is about.
	field string

	// honoured is whether a store built here reads the field. A field is
	// honoured or refused and there is no third answer: a field a caller set
	// that the store neither reads nor refuses is a belief about the store that
	// nothing will correct, and it is the finding this whole list exists for.
	honoured bool

	// why says where an honoured field is read, or what makes it impossible to
	// honour. It is required, because the decision is the point: a rule with no
	// reason is somebody having silenced this test.
	why string

	// values each set this field, and no other, to something a caller would
	// really write. There is more than one where the field has more than one
	// way of being set that this store has to answer for separately.
	values []func(*memory.Config)

	// beside sets the field this one is read beside, for a field that means
	// something only next to another. Such a field is honoured with the other
	// set and refused by name without it, because on its own it is a field
	// nothing reads, and the walk asks both: the value alone has to be refused
	// naming the field, and the value beside the other has to be accepted.
	// Nil for a field that stands on its own.
	beside func(*memory.Config)
}

// memoryConfigRules returns what this store does with each field of
// [memory.Config].
//
// It is a function returning a fresh list rather than a package-level table,
// for the reason [memory.EngineKinds] is one: a package-level slice or map is
// mutable global state whatever the intention.
func memoryConfigRules() []fieldRule {
	on := true
	return []fieldRule{
		{
			field: "ExpectedEntries", honoured: true,
			why:    "newStore passes it to the table it builds, so the tables start at the size the caller asked for",
			values: []func(*memory.Config){func(c *memory.Config) { c.ExpectedEntries = 1 << 10 }},
		},
		{
			field: "Shards", honoured: true,
			why:    "newStore builds that many partitions, and the descriptor publishes the number",
			values: []func(*memory.Config){func(c *memory.Config) { c.Shards = 8 }},
		},
		{
			field: "Front",
			why: "it is the selector a connection string puts where a host would go, and it picks " +
				"between the byte store's two front ends; a store of a K and a V is built by naming " +
				"its types rather than by parsing a string, so there is no string here for it to be " +
				"the front of",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.Front = "readmostly" },
				func(c *memory.Config) { c.Front = "balanced" },
			},
		},
		{
			field: "MaxKeyBytes",
			why:   "it bounds the length of a byte key, and a key of type K has the one size its type has",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.MaxKeyBytes = 64 },
				func(c *memory.Config) { c.MaxKeyBytes = 1 << 30 },
			},
		},
		{
			field: "MaxValueBytes",
			why:   "it bounds the length of a byte value, and a value of type V has the one size its type has",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.MaxValueBytes = 64 },
				func(c *memory.Config) { c.MaxValueBytes = math.MaxInt },
			},
		},
		{
			field: "MaxEntries", honoured: true,
			why:    "the store keeps the bound by refusing a write that would exceed it, and publishes it",
			values: []func(*memory.Config){func(c *memory.Config) { c.MaxEntries = 1 << 20 }},
		},
		{
			field:  "Eviction",
			why:    "every policy selects a bounded byte table, which holds bytes rather than a V",
			values: []func(*memory.Config){func(c *memory.Config) { c.Eviction = "lru" }},
		},
		{
			field: "Clock", honoured: true,
			why:    "newStore reads time from it, coarsely or precisely as Expiration.ClockResolution says",
			values: []func(*memory.Config){func(c *memory.Config) { c.Clock = clock.System{} }},
		},
		{
			field: "Hasher", honoured: true,
			why: "keyHasher in the constructor builds the table's hash function from it, by its type: a " +
				"hash.Maphash's seed goes to hash/maphash's comparable hashing, which is the route a nil " +
				"Hasher takes under a seed of its own, and a hash.Mix64Hasher's Uint64 is the route for a " +
				"K that is a builtin integer, which the constructor checks because Validate cannot see " +
				"K; TestTheFinaliserHashesEveryBuiltinIntegerKey and " +
				"TestASeededMaphashIsHonouredUnderItsSeed hold the route from outside, " +
				"TestTheFinaliserRefusesAKeyThatIsNotOneWord holds the constructor's refusal, and " +
				"every hasher that hashes bytes alone is refused, which " +
				"TestAHasherThatHashesBytesAloneIsRefused holds",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.Hasher = hash.NewMaphash() },
				func(c *memory.Config) { c.Hasher = hash.NewMix64Hasher() },
			},
		},
		{
			field: "Expiration", honoured: true,
			why: "all five of its fields are read: newStore keeps the sweeper's interval and budget, " +
				"the clock's resolution and whether expiry exists at all, and the strategy's name " +
				"decides whether startSweeper runs anything in the background, which is the whole " +
				"of what a strategy can decide here and is what the descriptor publishes",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.Expiration.Disabled = true },
				func(c *memory.Config) { c.Expiration.ClockResolution = time.Millisecond },
				func(c *memory.Config) { c.Expiration.SweepInterval = time.Second },
				func(c *memory.Config) { c.Expiration.SweepBudget = 8 },
				// The strategies this store cannot honour are refused rather
				// than honoured, which is
				// TestAStrategyThatChoosesKeysIsRefusedRatherThanGivenAShard's
				// property; the value here is one it does honour.
				func(c *memory.Config) { c.Expiration.Sweeper = "lazy" },
			},
		},
		{
			field: "Stats", honoured: true,
			why: "newStore selects the counters the mode names in newCounters, which are the ones the " +
				"byte store builds for that mode, the read path records through them behind " +
				"countsReads, Stats reports from them, and the descriptor publishes the mode and what " +
				"it makes of the figures; TestEveryStatisticsModeIsHonouredAsTheModeItNames holds each " +
				"of those through the public constructors",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.Stats = memory.StatsExact },
				func(c *memory.Config) { c.Stats = memory.StatsSampled },
			},
		},
		{
			field: "StatsSampleShift", honoured: true,
			why: "newCounters builds the sampled counters at the shift, so one read in two to the " +
				"power of it is counted and the descriptor's note names that factor rather than the " +
				"default; TestTheSampleShiftIsHonouredAsTheFactorItNames holds both through the " +
				"public constructors, and beside any mode but the sampled one it is refused by " +
				"name, because a shift on a store that counts every read, or none, is a field " +
				"nothing reads",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.StatsSampleShift = 7 },
				func(c *memory.Config) { c.StatsSampleShift = 8 },
			},
			beside: func(c *memory.Config) { c.Stats = memory.StatsSampled },
		},
		{
			field: "CheckContext",
			why:   "no operation here takes a context, so there is none to check",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.CheckContext = &on },
				func(c *memory.Config) { off := false; c.CheckContext = &off },
			},
		},
		{
			field: "Writer",
			why: "there is no managed writer here and no batch either, so every write is applied " +
				"on the calling goroutine before it returns and no two of them are ever waiting " +
				"together to be merged",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.Writer.QueueDepth = 8 },
				func(c *memory.Config) { c.Writer.WhenFull = memory.QueueReject },
				func(c *memory.Config) { c.Writer.WhenFull = 42 },
				func(c *memory.Config) { c.Writer.Coalescing = true },
			},
		},
		{
			field: "Engine",
			why: "every kind but this store's own names a byte table whose layout holds bytes rather " +
				"than a V; the kind a store does build is accepted, which is " +
				"TestConfigAcceptsItsOwnEngineKind's property, and the values here are kinds neither " +
				"front end builds",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.Engine = memory.EngineHAMT },
				func(c *memory.Config) { c.Engine = memory.EngineSyncMap },
			},
		},
		{
			field: "Admission",
			why: "a filter decides whether a new entry is worth the one it would displace, and this " +
				"store displaces nothing: at MaxEntries it refuses the write and keeps everything " +
				"it already holds",
			values: []func(*memory.Config){func(c *memory.Config) { c.Admission = "tinylfu" }},
		},
		{
			field: "EvictionSeed",
			why: "a seed makes the draws of an eviction policy and the sketch of an admission " +
				"filter repeatable, and this store builds neither: nothing here chooses a victim " +
				"or weighs a candidate, so there is no draw for a seed to fix",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.EvictionSeed = 1 },
				func(c *memory.Config) { c.EvictionSeed = math.MaxUint64 },
			},
		},
		{
			field: "MaxShardEntries",
			why: "it is the mean occupancy of an extendible-hashing directory's segments, and each " +
				"shard here is one map with no directory over it",
			values: []func(*memory.Config){
				func(c *memory.Config) { c.MaxShardEntries = 4096 },
				func(c *memory.Config) { c.MaxShardEntries = 1 << 20 },
			},
		},
		{
			field: "OrderedScan",
			why: "a bytewise order needs a byte image of a key, and a key here is a K that this " +
				"store hashes and compares for equality and never renders as bytes",
			values: []func(*memory.Config){func(c *memory.Config) { c.OrderedScan = true }},
		},
		{
			field:  "WatchBuffer",
			why:    "this store publishes no events, so nothing can subscribe and nothing can fall behind",
			values: []func(*memory.Config){func(c *memory.Config) { c.WatchBuffer = 16 }},
		},
		{
			field: "Name", honoured: true,
			why:    "the descriptor carries it, so two stores in one process can be told apart",
			values: []func(*memory.Config){func(c *memory.Config) { c.Name = "a name" }},
		},
	}
}

// Every field of [memory.Config] is either refused here or listed as
// deliberately honoured, and the walk that says so is reflective so that it
// cannot go stale.
//
// The defect this closes: [generic.Config.Validate] refused the fields a
// generic store cannot honour by enumerating them, and the tests repeated the
// enumeration. Add a field to [memory.Config] that this store cannot honour and
// nothing failed. It was accepted in silence, the store never read it, and the
// caller was left believing they had configured something, which is the finding
// this checkpoint opened with, returning in its original shape by the one route
// the list could not cover.
//
// So the list is walked against the struct rather than written out beside it. A
// field added to [memory.Config] fails this test until somebody decides which
// of the two it is here and writes down why, and a field removed fails it too,
// because a rule about a field that no longer exists is a decision nobody can
// check.
//
// Both roles are asked because the two front ends build different structures
// and the engine field is answered per role.
func TestEveryFieldOfMemoryConfigIsRefusedOrDeliberatelyHonoured(t *testing.T) {
	rules := memoryConfigRules()

	byName := make(map[string]fieldRule, len(rules))
	for _, r := range rules {
		if _, dup := byName[r.field]; dup {
			t.Fatalf("there are two rules for %s, so which one is being kept is not decidable", r.field)
		}
		if r.why == "" {
			t.Errorf("the rule for %s gives no reason, and the reason is the decision", r.field)
		}
		if len(r.values) == 0 {
			t.Errorf("the rule for %s sets nothing, so it asserts nothing about the field", r.field)
		}
		byName[r.field] = r
	}

	cfgType := reflect.TypeFor[memory.Config]()
	fieldType := cfgType
	for fieldIndex, fieldCount := 0, fieldType.

		// A caller cannot set one, so this store cannot be asked to honour
		// it. There are none today; this is here so that adding one does
		// not fail the test for the wrong reason.
		NumField(); fieldIndex < fieldCount; fieldIndex++ {
		f := fieldType.Field(fieldIndex)
		if !f.IsExported() {

			continue
		}
		if _, ok := byName[f.Name]; !ok {
			t.Errorf("memory.Config has a field %s that this store neither refuses nor lists as "+
				"honoured. Decide which it is: if a store of a K and a V can read it, add it to "+
				"memoryConfigRules as honoured and say where it is read; if it cannot, refuse it in "+
				"generic.Config.Validate and add it here. Accepting it in silence is a field the "+
				"caller set that the store never reads.", f.Name)
		}
	}

	for name := range byName {
		if _, ok := cfgType.FieldByName(name); !ok {
			t.Errorf("there is a rule for a field %s that memory.Config has not got, so it is a "+
				"decision about nothing", name)
		}
	}

	// A field added to a nested struct is the same defect by a longer route,
	// and the walk above does not see it: it reads Config's own fields, so the
	// rule for Expiration or for Writer keeps satisfying it however many fields
	// those structs grow. A drain timeout added to [memory.WriterConfig], which
	// a caller reaches as memory.Config{Writer: {DrainTimeout: ...}}, was
	// accepted by this store in silence and by this test as well. Config has
	// fifteen fields of its own and nineteen real decisions in it, and the four
	// the walk could not see are the likeliest place for a new knob to land.
	//
	// So a rule about a struct has to reach every field of that struct between
	// its values, and a new field there fails this until somebody sets it.
	for _, r := range rules {
		f, ok := cfgType.FieldByName(r.field)
		if !ok || f.Type.Kind() != reflect.Struct {
			continue
		}
		reached := map[string]bool{}
		for _, set := range r.values {
			var m memory.Config
			set(&m)
			nested := reflect.ValueOf(m).FieldByIndex(f.Index)
			for i := range nested.NumField() {
				if nf := nested.Type().Field(i); nf.IsExported() && !nested.Field(i).IsZero() {
					reached[nf.Name] = true
				}
			}
		}
		fieldType2 := f.Type
		for fieldIndex2, fieldCount2 := 0, fieldType2.NumField(); fieldIndex2 < fieldCount2; fieldIndex2++ {
			nf := fieldType2.Field(fieldIndex2)
			if !nf.IsExported() || reached[nf.Name] {
				continue
			}
			t.Errorf("the rule for %s never sets %s.%s, so this store has never been asked what it "+
				"does with it. Add a value that sets it: a field reachable from memory.Config that "+
				"nothing here exercises is a field the caller can set and the store need never read.",
				r.field, r.field, nf.Name)
		}

	}

	for _, forEngine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, r := range rules {
			for i, set := range r.values {
				t.Run(forEngine.String()+"/"+r.field+"/"+strconv.Itoa(i), func(t *testing.T) {
					var m memory.Config
					set(&m)
					assertSetsOnly(t, m, r.field)

					if r.beside != nil {
						// Alone it is a field nothing reads, and has to be
						// refused as one, by name, before the companion is set.
						alone := generic.Config[int]{Memory: m}.Validate(forEngine)
						if alone == nil {
							t.Fatalf("%s set on its own was accepted, and it is read only beside another field: "+
								"a caller who set it alone has configured nothing", r.field)
						}
						if !strings.Contains(alone.Error(), r.field) {
							t.Errorf("the refusal of %s on its own does not name it: %v", r.field, alone)
						}
						r.beside(&m)
					}

					err := generic.Config[int]{Memory: m}.Validate(forEngine)
					if r.honoured {
						if err != nil {
							t.Errorf("%s is listed as honoured, because %s, and was refused: %v",
								r.field, r.why, err)
						}
						return
					}
					if err == nil {
						t.Fatalf("%s was accepted, and this store cannot honour it: %s", r.field, r.why)
					}
					if !errors.Is(err, iqkvs.ErrInvalidArgument) {
						t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
					}
					if !strings.Contains(err.Error(), r.field) {
						t.Errorf("the refusal does not name %s, so the caller cannot tell which line "+
							"to change: %v", r.field, err)
					}
				})
			}
		}
	}
}

// assertSetsOnly checks that a rule's value set the field the rule is about and
// nothing else.
//
// Without it a rule could be kept by a setter that writes a different field,
// and the refusal it saw would be about that other field. The check is
// reflective for the same reason the walk above is: it has to hold for a field
// nobody has added yet.
func assertSetsOnly(t *testing.T, cfg memory.Config, field string) {
	t.Helper()
	v := reflect.ValueOf(cfg)
	for i := range v.NumField() {
		f := v.Type().Field(i)
		if !f.IsExported() {
			continue
		}
		switch zero := v.Field(i).IsZero(); {
		case f.Name == field && zero:
			t.Fatalf("the rule for %s leaves it at its zero value, which asks this store nothing",
				field)
		case f.Name != field && !zero:
			t.Fatalf("the rule for %s also sets %s, so whatever it sees is not about %s alone",
				field, f.Name, field)
		}
	}
}

// A store that named a strategy runs that strategy, and the one that reclaims
// nothing reclaims nothing.
//
// The defect: [memory.ExpirationConfig.Sweeper] was accepted by this store's
// door and read by nothing behind it, so every name got the fixed ticker the
// package has always had. generic.NewBalanced with the sweeper set to "lazy"
// swept sixty-four of sixty-four entries in the background, which is the
// opposite of what that strategy is documented to do and the opposite of what a
// caller measuring the floor of criterion 14 would be measuring.
//
// What is asserted is the schedule rather than a duration, because a duration
// is what expiry reclamation measures and a test that asserted one would be asserting a
// number in a comment. A lazy store takes no pass at all, so the count of
// passes is exact and there is nothing to wait for; the entries are gone from
// view because a read filters against the clock, and still occupying their
// slots because nothing reclaimed them.
//
// The sweep interval is shorter than the default so that the store with no
// strategy has time to make the passes this one does not, which is the contrast
// the assertion is about. Everything else is the default.
//
// Each wait is twenty intervals and then for as long as the stores' own
// goroutines take, which is a wait for them rather than a longer window. What is
// asserted after it is decided by goroutines other than the test's: the one
// that refreshes a store's clock, which is what a read filters against, and the
// one that takes the passes of the store with no strategy. On a loaded machine
// either can still be waiting for a processor when the test's goroutine wakes
// from a sleep. Stopping the process on Linux for four hundred milliseconds of
// every four hundred and five failed the contrast below in nine runs of twenty,
// with no pass made by a store whose interval had come round twenty times on
// the wall clock.
func TestALazySweeperReclaimsNothingInTheBackground(t *testing.T) {
	const entries = 64
	interval := 10 * time.Millisecond

	fill := func(t *testing.T, sweeper string) *generic.Balanced[string, int] {
		t.Helper()
		s := generic.NewBalanced[string, int](generic.Config[int]{Memory: memory.Config{
			Expiration: memory.ExpirationConfig{SweepInterval: interval, Sweeper: sweeper},
		}})
		t.Cleanup(func() { _ = s.Close() })
		for i := range entries {
			if err := s.SetTTL(strconv.Itoa(i), i, time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
		return s
	}

	lazy := fill(t, "lazy")
	busy := fill(t, "")
	time.Sleep(20 * interval)
	untilTheStoresCatchUp(func() bool { return lazy.Len() == 0 && busy.Stats().SweepRuns != 0 })

	if st := lazy.Stats(); st.SweepRuns != 0 || st.SweepReclaimed != 0 {
		t.Errorf("the lazy strategy made %d background passes and reclaimed %d entries, and it is "+
			"the strategy that reclaims nothing", st.SweepRuns, st.SweepReclaimed)
	}
	if got := lazy.Stats().Entries; got != entries {
		t.Errorf("the lazy store holds %d slots and nothing has reclaimed any of the %d it was "+
			"given", got, entries)
	}
	if got := lazy.Len(); got != 0 {
		t.Errorf("the lazy store shows %d entries, and an expired entry is invisible from the "+
			"instant it expires whatever has reclaimed it", got)
	}
	if _, ok := lazy.Get("0"); ok {
		t.Error("an expired entry was visible, so reclamation has been confused with expiry")
	}

	// The contrast, and what stops the assertion above being kept by a store
	// that sweeps nothing at all.
	if st := busy.Stats(); st.SweepRuns == 0 {
		t.Error("a store that named no strategy made no background pass either, so the lazy store " +
			"above proves nothing about the strategy")
	}

	// A strategy chooses when the store looks by itself. It is not a veto over
	// a caller asking for the memory back.
	lazy.Sweep()
	if got := lazy.Stats().Entries; got != 0 {
		t.Errorf("Sweep left %d slots occupied in a lazy store, so a caller has no way to reclaim "+
			"under the strategy that reclaims nothing on its own", got)
	}

	// And the same thing on a bounded store, which is the case the assertion
	// above was silently avoiding. A bound reclaims when a write it would
	// otherwise refuse asks it to, and that reclamation is not a pass: while it
	// was counted as one, this test only held because the store it built had no
	// bound, so it proved the strategy for unbounded stores and nothing at all
	// for the ones a caller runs under pressure. See
	// TestARefusedWriteIsNotASweepPass.
	bounded := generic.NewBalanced[string, int](generic.Config[int]{Memory: memory.Config{
		MaxEntries: entries,
		Expiration: memory.ExpirationConfig{SweepInterval: interval, Sweeper: "lazy"},
	}})
	t.Cleanup(func() { _ = bounded.Close() })
	for round := range 2 {
		for i := range entries {
			if err := bounded.SetTTL(strconv.Itoa(round*entries+i), i, time.Millisecond); err != nil {
				t.Fatalf("round %d: the bound refused a write over entries that had all expired: %v",
					round, err)
			}
		}
		time.Sleep(20 * interval)
		untilTheStoresCatchUp(func() bool { return bounded.Len() == 0 })
	}
	if st := bounded.Stats(); st.SweepRuns != 0 {
		t.Errorf("a bounded lazy store made %d passes, and it is the strategy whose own descriptor "+
			"note promises that nothing frees an expired entry by itself", st.SweepRuns)
	}
	if st := bounded.Stats(); st.SweepReclaimed == 0 {
		t.Error("the bound never gave an entry back, so this store never took the path the " +
			"assertion above is about")
	}
}

// untilTheStoresCatchUp polls until caught holds, for up to ten seconds, and
// says nothing either way: the assertions after it fail with their own message
// if it never did. caught is a condition the stores' own goroutines bring about,
// a clock refreshed or a pass taken, and the patience is not a window any wait
// is expected to need. It turns one of those goroutines having stopped into a
// failure rather than a hang.
func untilTheStoresCatchUp(caught func() bool) {
	for giveUp := time.Now().Add(10 * time.Second); !caught() && time.Now().Before(giveUp); {
		time.Sleep(time.Millisecond)
	}
}

// The default sweep keeps reclaiming, pass after pass.
//
// It is the other half of the property above, and it is the half a pass can
// break quietly: a store that reclaimed its first batch and then looked idle
// for ever would pass any test that only wrote once.
//
// The interval is shorter than the default so that two rounds of reclamation
// fit in a test rather than in two seconds of waiting. What is asserted is that
// reclamation happens at all and happens again after the second write, never
// how quickly, because how quickly is what expiry reclamation measures.
func TestTheDefaultSweepKeepsReclaimingPassAfterPass(t *testing.T) {
	s := generic.NewBalanced[string, int](generic.Config[int]{Memory: memory.Config{
		Expiration: memory.ExpirationConfig{SweepInterval: 10 * time.Millisecond},
	}})
	t.Cleanup(func() { _ = s.Close() })

	for round := range 2 {
		for i := range 32 {
			if err := s.SetTTL(strconv.Itoa(round*32+i), i, time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
		deadline := time.Now().Add(10 * time.Second)
		for s.Stats().Entries != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if got := s.Stats().Entries; got != 0 {
			t.Fatalf("round %d left %d slots occupied, so the pass stopped coming back to them",
				round, got)
		}
	}
}

// Every strategy is either honoured exactly or refused with the reason, and
// there is no third answer.
//
// The defect: this store accepted all four of them and gave each one a shard
// index where the strategy had asked for a key. A strategy holds one deadline
// per shard that way however many keys expire, so incremental, wheel and heap
// were one behaviour under three names, and a caller who chose between them
// chose nothing while believing they had. Naming a key is what the byte store
// carries through engine.Engine.ExpireKeys; a key here is of type K and a
// strategy files a string, so this store refuses the strategies that need one
// rather than accepting them and meaning something else.
//
// The rule is asserted rather than the list, so a strategy added to
// memory/internal/expire lands on the right side of it or fails here. A name
// this store accepts must reclaim nothing in the background, which is the whole
// of what a strategy decides here and needs no key to do; a name it refuses
// must say so naming the field, the value, and what is honoured instead. The
// two counts at the end are what stops the whole thing being kept by a store
// that accepted everything or refused everything.
func TestEverySweeperStrategyIsHonouredExactlyOrRefusedWithItsReason(t *testing.T) {
	const entries = 32
	interval := 10 * time.Millisecond

	var honoured []string
	refusals := map[string]string{}

	for _, name := range memory.SweeperStrategies() {
		cfg := generic.Config[int]{Memory: memory.Config{
			Expiration: memory.ExpirationConfig{SweepInterval: interval, Sweeper: name},
		}}

		// Both front ends answer alike. The reason is about the key type, which
		// neither structure changes, so a store that refused a strategy through
		// one constructor and ran it through the other would be describing the
		// wrong thing as the obstacle.
		cow, striped := cfg.Validate(memory.EngineCOW), cfg.Validate(memory.EngineStriped)
		if (cow == nil) != (striped == nil) {
			t.Errorf("%s is accepted by one engine and refused by the other: cow %v, striped %v",
				name, cow, striped)
			continue
		}
		if cow != nil {
			if !errors.Is(cow, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal of %s does not wrap ErrInvalidArgument: %v", name, cow)
			}
			refusals[name] = cow.Error()
			assertPanics(t, func() { generic.NewBalanced[string, int](cfg) })
			assertPanics(t, func() { generic.NewReadMostly[string, int](cfg) })
			continue
		}

		honoured = append(honoured, name)
		t.Run(name, func(t *testing.T) {
			for _, s := range []*generic.Balanced[string, int]{
				generic.NewBalanced[string, int](cfg),
			} {
				t.Cleanup(func() { _ = s.Close() })
				for i := range entries {
					if err := s.SetTTL(strconv.Itoa(i), i, time.Millisecond); err != nil {
						t.Fatal(err)
					}
				}
				// Twenty intervals, and then until the store's own clock is
				// past the deadlines; see
				// TestALazySweeperReclaimsNothingInTheBackground.
				time.Sleep(20 * interval)
				untilTheStoresCatchUp(func() bool { return s.Len() == 0 })

				// Reclaiming nothing is the one thing a strategy can decide
				// here, so a name this store accepted has to be a name that
				// decides that. Anything else was accepted and then not done.
				if st := s.Stats(); st.SweepRuns != 0 || st.SweepReclaimed != 0 {
					t.Errorf("%s was accepted and made %d background passes reclaiming %d entries, "+
						"so it was accepted for a behaviour this store cannot give it",
						name, st.SweepRuns, st.SweepReclaimed)
				}
				if got := s.Stats().Entries; got != entries {
					t.Errorf("%s left %d of %d slots occupied, and it is a strategy that reclaims "+
						"nothing", name, got, entries)
				}
				if got := s.Len(); got != 0 {
					t.Errorf("%s shows %d entries, and an expired entry is invisible from the "+
						"instant it expires whatever has reclaimed it", name, got)
				}
				if got := s.Descriptor().Expiration; got != iqkvs.LogicallyEnforced {
					t.Errorf("%s describes its expiry as %v, and nothing in the store reclaims", name, got)
				}
			}
		})
	}

	switch {
	case len(honoured) == 0:
		t.Fatal("this store honours no named strategy at all, so the refusals below prove nothing")
	case len(refusals) == 0:
		t.Fatal("every named strategy was accepted, which is the state this test exists to catch: " +
			"a strategy that chooses keys cannot be honoured by a store that can only offer a shard")
	}

	// The refusal has to leave the caller with the correction in hand: the
	// field, the value they wrote, and the values that would work.
	for name, msg := range refusals {
		if !strings.Contains(msg, "Expiration.Sweeper") {
			t.Errorf("the refusal of %s does not name the field: %s", name, msg)
		}
		if !strings.Contains(msg, strconv.Quote(name)) {
			t.Errorf("the refusal of %s does not say which value was set: %s", name, msg)
		}
		for _, ok := range honoured {
			if !strings.Contains(msg, strconv.Quote(ok)) {
				t.Errorf("the refusal of %s does not tell the caller that %q is honoured: %s",
					name, ok, msg)
			}
		}
	}
}

// A name nothing has is refused by the field's own name, so that the caller's
// next line is the correction, and it is refused for a different reason from a
// strategy this store cannot honour.
func TestASweeperNameNothingHasIsRefused(t *testing.T) {
	cfg := generic.Config[int]{Memory: memory.Config{
		Expiration: memory.ExpirationConfig{Sweeper: "not-a-strategy"},
	}}
	err := cfg.Validate(memory.EngineStriped)
	if err == nil {
		t.Fatal("a strategy name this package has not got was accepted, so a caller's typo becomes " +
			"whatever the default does")
	}
	if !strings.Contains(err.Error(), "Expiration.Sweeper") {
		t.Errorf("the refusal does not name the field: %v", err)
	}
	if !strings.Contains(err.Error(), "memory.SweeperStrategies()") {
		t.Errorf("the refusal does not send the caller to the list of names: %v", err)
	}
	assertPanics(t, func() { generic.NewBalanced[string, int](cfg) })
}

// The four options this store cannot honour are refused at the constructor as
// well as at [generic.Config.Validate].
//
// Both doors matter, because almost nobody calls Validate: a caller hands the
// configuration to a constructor, and a constructor that built a store from a
// configuration Validate refuses would be the silent acceptance this whole list
// exists to prevent, reachable by the one route nothing was checking.
func TestTheOptionsThisStoreCannotHonourAreRefusedAtTheConstructorToo(t *testing.T) {
	for _, c := range []struct {
		name  string
		cfg   memory.Config
		names string
	}{
		{"admission", memory.Config{Admission: "tinylfu"}, "Admission"},
		{"segment occupancy", memory.Config{MaxShardEntries: 4096}, "MaxShardEntries"},
		{"ordered iteration", memory.Config{OrderedScan: true}, "OrderedScan"},
		{"coalescing", memory.Config{Writer: memory.WriterConfig{Coalescing: true}}, "Writer.Coalescing"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := generic.Config[int]{Memory: c.cfg}
			err := cfg.Validate(memory.EngineCOW)
			if err == nil {
				t.Fatalf("%s was accepted by a store that never reads it", c.names)
			}
			if !strings.Contains(err.Error(), c.names) {
				t.Errorf("the refusal does not name %s: %v", c.names, err)
			}
			assertPanics(t, func() { generic.NewReadMostly[string, int](cfg) })
			assertPanics(t, func() { generic.NewBalanced[string, int](cfg) })
		})
	}
}

// A bounded store takes a write once its entries have expired, whatever
// strategy it is running.
//
// This is the defect that made [memory.ExpirationConfig.Sweeper] change what an
// operation is allowed to do rather than only when memory comes back. A bound
// counts what the store holds, and an entry whose deadline has passed is held
// until something reclaims it, so a bounded store filled with entries that have
// since expired refused every new key: for up to one sweep interval under the
// pass this store makes by default, and for ever under a strategy that reclaims
// nothing, since nothing there ever gave the slots back. Len said nought, Stats
// said full, and a Sweep by hand was the only way out.
//
// It is also the regression this front end shipped rather than inherited. While
// the strategy was accepted and read by nothing, the fixed pass reclaimed
// within an interval and the write succeeded; honouring the option without this
// path turned a working store into a wedged one.
//
// The sweep interval is left at its default, which is what makes this the
// reproduction rather than a test of the background pass: the write below
// happens long before any pass is due, so nothing but the refusal path itself
// can be what lets it in.
func TestABoundedStoreTakesAWriteAfterItsEntriesExpire(t *testing.T) {
	const (
		bound = 64
		ttl   = 20 * time.Millisecond
	)

	for _, name := range acceptedSweepers(t) {
		t.Run(sweeperName(name), func(t *testing.T) {
			cfg := generic.Config[int]{Memory: memory.Config{
				MaxEntries: bound,
				Expiration: memory.ExpirationConfig{Sweeper: name},
			}}
			bothEngines(t, cfg, func(t *testing.T, s store[int]) {
				for i := range bound {
					if err := s.SetTTL(strconv.Itoa(i), i, ttl); err != nil {
						t.Fatalf("filling the store to its bound: %v", err)
					}
				}
				// Twice the time-to-live, so that the entries are past it under
				// a coarse clock as well as an exact one. The coarse clock is
				// advanced by a goroutine of its own, and on a loaded runner
				// with two processors that goroutine can be late: a Windows run
				// under the race detector found all sixty-four entries alive
				// after the sleep. So the store is given until the deadline to
				// say they have gone, and it fails only if it never does.
				time.Sleep(2 * ttl)
				for deadline := time.Now().Add(5 * time.Second); s.Len() != 0 && time.Now().Before(deadline); {
					time.Sleep(ttl)
				}

				if n := s.Len(); n != 0 {
					t.Fatalf("after the entries expired the store says it holds %d of them", n)
				}

				if err := s.Set("after", 1); err != nil {
					t.Fatalf("a store holding nothing refused a write: %v", err)
				}
				if n := s.Len(); n != 1 {
					t.Fatalf("after the write the store says it holds %d entries rather than 1", n)
				}
				// The refusal was withdrawn rather than counted, because a
				// caller that was served was not rejected.
				if r := s.Stats().Rejected; r != 0 {
					t.Errorf("the store counted %d rejections and refused nothing", r)
				}
			})
		})
	}
}

// A store that really is full is still refused, and told so once.
//
// It is the other side of the reclamation above, and the side that would be
// easy to lose: a write that makes room by sweeping and then finds none must
// come back with the capacity error rather than retry until something gives.
func TestABoundedStoreWithNothingToReclaimStillRefuses(t *testing.T) {
	const bound = 8
	for _, name := range acceptedSweepers(t) {
		t.Run(sweeperName(name), func(t *testing.T) {
			s := generic.NewBalanced[string, int](generic.Config[int]{Memory: memory.Config{
				MaxEntries: bound,
				Expiration: memory.ExpirationConfig{Sweeper: name},
			}})
			t.Cleanup(func() { _ = s.Close() })

			for i := range bound {
				if err := s.SetTTL(strconv.Itoa(i), i, time.Hour); err != nil {
					t.Fatal(err)
				}
			}
			err := s.Set("beyond", 1)
			if !errors.Is(err, iqkvs.ErrCapacity) {
				t.Fatalf("a full store admitted a new key: %v", err)
			}
			if n := s.Len(); n != bound {
				t.Errorf("the refused write left %d entries under a bound of %d", n, bound)
			}
			if r := s.Stats().Rejected; r != 1 {
				t.Errorf("one refusal was counted %d times", r)
			}
		})
	}
}

// A store whose strategy reclaims nothing says so in its descriptor.
//
// The portable interface's native models mean the store expires entries itself,
// and its logically enforced model means it filters them on read and leaves
// them occupying space. Under a strategy that reclaims nothing the second is
// what happens, and this store described the first, because it described no
// expiry model at all: a store running the strategy that frees nothing
// published a description byte for byte identical to one that sweeps. A caller
// reading it to decide whether they have to reclaim by hand was told nothing.
//
// It is also what [memory.ExpirationConfig.Sweeper] promises a caller of either
// front end, which is why it is asserted here in the same words the byte store
// is held to.
func TestTheExpirationModelSaysWhetherTheStoreReclaims(t *testing.T) {
	for _, name := range acceptedSweepers(t) {
		t.Run(sweeperName(name), func(t *testing.T) {
			cfg := generic.Config[int]{Memory: memory.Config{
				Expiration: memory.ExpirationConfig{Sweeper: name},
			}}
			bothEngines(t, cfg, func(t *testing.T, s store[int]) {
				want := iqkvs.NativeCoarse
				if name != "" {
					// The only names this store accepts are the ones that
					// reclaim nothing; TestEverySweeperStrategyIsHonouredExactly-
					// OrRefusedWithItsReason is what holds that.
					want = iqkvs.LogicallyEnforced
				}
				d := s.Descriptor()
				if d.Expiration != want {
					t.Errorf("a store running %q describes its expiry as %v, want %v",
						name, d.Expiration, want)
				}
				if d.Sweeper != name {
					t.Errorf("the descriptor names %q as the strategy and the store was given %q",
						d.Sweeper, name)
				}
				if want != iqkvs.LogicallyEnforced {
					return
				}
				// A model a caller has to act on comes with what to do about
				// it, because no field of the descriptor carries that.
				if len(d.Notes) == 0 {
					t.Fatalf("a store that reclaims nothing left the caller no note saying so: %+v", d)
				}
				note := strings.Join(d.Notes, " ")
				for _, want := range []string{"overwritten", "Sweep", "bound"} {
					if !strings.Contains(note, want) {
						t.Errorf("the note does not say memory comes back when the key is %s: %s",
							want, note)
					}
				}
				if !strings.Contains(d.Implementation, "logically-enforced") {
					t.Errorf("the line that reaches a log does not distinguish this store from one "+
						"that sweeps: %s", d.Implementation)
				}
			})
		})
	}
}

// acceptedSweepers returns the empty name and every named strategy this store
// honours, which is what a property about strategies is written over.
//
// It asks [generic.Config.Validate] rather than naming them, so a strategy that
// changes side, or a new one, is swept up by every test that uses this rather
// than by the one that happened to list it.
func acceptedSweepers(t *testing.T) []string {
	t.Helper()
	accepted := []string{""}
	for _, name := range memory.SweeperStrategies() {
		cfg := generic.Config[int]{Memory: memory.Config{
			Expiration: memory.ExpirationConfig{Sweeper: name},
		}}
		if cfg.Validate(memory.EngineStriped) == nil {
			accepted = append(accepted, name)
		}
	}
	return accepted
}

// sweeperName gives the empty strategy a name a subtest can be called by.
func sweeperName(name string) string {
	if name == "" {
		return "default"
	}
	return name
}

// Each statistics mode a caller can select is honoured by this store as the
// mode it named, through the public constructors: off reports nothing and says
// so, exact counts every read, sampled reports estimates and says so, and the
// descriptor says which mode a store is in and, for the modes that count, what
// that makes of the figures. This is the test the rule for Stats in
// memoryConfigRules points at, because a rule that says a field is honoured is
// a claim about behaviour and the walk only checks that the value is accepted.
//
// The sampled figures are held to being estimates rather than to a value: what
// is asserted is that they are multiples of a sampling factor, that they are
// marked as sampled, and that over enough reads something was counted at all.
// The estimator's accuracy is memstats' property and is held there.
func TestEveryStatisticsModeIsHonouredAsTheModeItNames(t *testing.T) {
	const reads = 1 << 14
	for _, mode := range []memory.StatsMode{memory.StatsOff, memory.StatsExact, memory.StatsSampled} {
		t.Run(mode.String(), func(t *testing.T) {
			cfg := generic.Config[int]{Memory: memory.Config{Stats: mode}}
			bothEngines(t, cfg, func(t *testing.T, s store[int]) {
				if err := s.Set("k", 1); err != nil {
					t.Fatal(err)
				}
				for range reads {
					s.Get("k")
				}
				s.Get("absent")

				st := s.Stats()
				d := s.Descriptor()
				if d.Stats != mode {
					t.Errorf("the descriptor says the mode is %s", d.Stats)
				}
				var accountingNotes int
				for _, note := range d.Notes {
					if strings.Contains(note, "read accounting") {
						accountingNotes++
						if mode == memory.StatsSampled && !strings.Contains(note, "estimate") {
							t.Errorf("the note does not say the figures are estimates: %q", note)
						}
					}
				}

				switch mode {
				case memory.StatsOff:
					if st.ReadAccounting || st.Sampled || st.Gets != 0 || st.Hits != 0 || st.Misses != 0 {
						t.Errorf("a store with statistics off reports %+v", st)
					}
					if accountingNotes != 0 {
						t.Errorf("a store with statistics off describes its accounting: %v", d.Notes)
					}
					if strings.Contains(d.Implementation, "accounting") {
						t.Errorf("a store with statistics off logs its accounting: %s", d.Implementation)
					}
				case memory.StatsExact:
					if !st.ReadAccounting || st.Sampled {
						t.Errorf("a store with exact statistics reports accounting %t and sampled %t",
							st.ReadAccounting, st.Sampled)
					}
					if st.Gets != reads+1 || st.Hits != reads || st.Misses != 1 {
						t.Errorf("exact counted %d gets, %d hits and %d misses of %d reads and one miss",
							st.Gets, st.Hits, st.Misses, reads)
					}
					if accountingNotes != 1 || !strings.Contains(d.Implementation, "read accounting exact") {
						t.Errorf("a store with exact statistics is described by %v and %q", d.Notes, d.Implementation)
					}
				case memory.StatsSampled:
					if !st.ReadAccounting || !st.Sampled {
						t.Errorf("a store with sampled statistics reports accounting %t and sampled %t",
							st.ReadAccounting, st.Sampled)
					}
					if st.Gets == 0 {
						t.Errorf("sampled counted nothing over %d reads", reads)
					}
					// One read in a power of two is what the mode says, so
					// every figure is a multiple of that power, each on its
					// own: the three checks used to be one conjunction, which
					// passed figures that were multiples of nothing. The hit
					// ratio of a store read for one present key is one to
					// within the miss that was sampled or was not.
					if st.Gets%128 != 0 || st.Hits%128 != 0 || st.Misses%128 != 0 {
						t.Errorf("sampled reports %d gets, %d hits and %d misses, which one read in 128 does not produce",
							st.Gets, st.Hits, st.Misses)
					}
					if ratio := st.HitRatio(); ratio < 0.9 {
						t.Errorf("sampled reports a hit ratio of %v for a store read for one present key", ratio)
					}
					if accountingNotes != 1 || !strings.Contains(d.Implementation, "read accounting sampled") {
						t.Errorf("a store with sampled statistics is described by %v and %q", d.Notes, d.Implementation)
					}
				default:
					t.Fatalf("mode %s is not one this test knows", mode)
				}
				// The write side is exact whatever the mode.
				if st.Sets != 1 {
					t.Errorf("Sets is %d after one write", st.Sets)
				}
			})
		})
	}
}

// The sampling shift a caller sets is the factor this store counts at, through
// both public constructors, and the descriptor's note names that factor rather
// than the default; zero is the default and names the default's factor. This
// is the test the rule for StatsSampleShift in memoryConfigRules points at.
//
// The note is what makes this deterministic: it is built from the factor the
// counters were actually given, so a store that ignored the field would
// describe itself at the default whatever was asked. The figures are held to
// being multiples of the factor asked for, each on its own. The estimator's
// accuracy is memstats' property and is held there.
func TestTheSampleShiftIsHonouredAsTheFactorItNames(t *testing.T) {
	const reads = 1 << 14
	for _, c := range []struct {
		shift  int
		factor uint64
	}{
		{0, 128},
		{7, 128},
		{8, 256},
	} {
		t.Run("shift="+strconv.Itoa(c.shift), func(t *testing.T) {
			cfg := generic.Config[int]{Memory: memory.Config{Stats: memory.StatsSampled, StatsSampleShift: c.shift}}
			bothEngines(t, cfg, func(t *testing.T, s store[int]) {
				if err := s.Set("k", 1); err != nil {
					t.Fatal(err)
				}
				for range reads {
					s.Get("k")
				}
				s.Get("absent")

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

				d := s.Descriptor()
				if d.Stats != memory.StatsSampled {
					t.Errorf("the descriptor says the mode is %s", d.Stats)
				}
				want := "one read in " + strconv.FormatUint(c.factor, 10) + " is counted"
				var noted bool
				for _, note := range d.Notes {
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
					t.Errorf("a sampled store carries no note about its sampling: %v", d.Notes)
				}
			})
		})
	}
}

// Stats reports the read-write ratio against the writes it reports, on both
// engines.
//
// The snapshot takes the ratio from the write counters it finds in the
// destination, so the store has to fill them in before it asks; see
// [memstats.Counters.Snapshot]. That order was promised in a comment and held
// by nothing above memstats: filling the writes in after the snapshot passed
// every test, because no test read the ratio. Six reads over three writes is
// two, exactly, in the mode that counts every read, and a store that counts
// nothing reports no ratio however many writes it has made.
func TestStatsTakesTheReadWriteRatioAgainstTheWrites(t *testing.T) {
	cfg := generic.Config[int]{Memory: memory.Config{Stats: memory.StatsExact}}
	bothEngines(t, cfg, func(t *testing.T, s store[int]) {
		for _, key := range []string{"a", "b"} {
			if err := s.Set(key, 1); err != nil {
				t.Fatal(err)
			}
		}
		s.Delete("a")
		for range 3 {
			s.Get("b")
			s.Get("absent")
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

	bothEngines(t, generic.Config[int]{}, func(t *testing.T, s store[int]) {
		if err := s.Set("a", 1); err != nil {
			t.Fatal(err)
		}
		s.Get("a")
		if st := s.Stats(); st.ObservedReadWriteRatio != 0 || st.Sets != 1 {
			t.Errorf("a store that counts no reads reports a ratio of %v over %d writes",
				st.ObservedReadWriteRatio, st.Sets)
		}
	})
}

// byteHasher is a hasher of the caller's own: the two methods the interface
// asks for and nothing else, which is every hasher a caller outside this module
// can write.
type byteHasher struct{}

func (byteHasher) String(s string) uint64 { return uint64(len(s)) }
func (byteHasher) Bytes(b []byte) uint64  { return uint64(len(b)) }

// builtinInteger is the set of key types the finaliser hashes, written out here
// rather than taken from the package so that the test says which types it
// holds the store to.
type builtinInteger interface {
	int | int8 | int16 | int32 | int64 | uint | uint8 | uint16 | uint32 | uint64 | uintptr
}

// keyed is what both engines offer over a K, for a test body that is about the
// key type and so cannot use the string-keyed store the other tests share.
type keyed[K comparable, V any] interface {
	generic.Store[K, V]
	All() iter.Seq2[K, V]
	Descriptor() generic.Descriptor
}

// bothEnginesOver runs fn against each engine built over K, for the reason
// bothEngines does: the hash is settled above the table, so a route one engine
// took and the other did not is a defect in whichever is not being read.
func bothEnginesOver[K comparable, V any](
	t *testing.T, cfg generic.Config[V], fn func(t *testing.T, s keyed[K, V]),
) {
	t.Helper()
	t.Run("read-mostly", func(t *testing.T) {
		s := generic.NewReadMostly[K, V](cfg)
		t.Cleanup(func() { _ = s.Close() })
		fn(t, s)
	})
	t.Run("balanced", func(t *testing.T) {
		s := generic.NewBalanced[K, V](cfg)
		t.Cleanup(func() { _ = s.Close() })
		fn(t, s)
	})
}

// walkFollowsHash checks that a walk of a store visits its keys shard by shard
// in the order hash assigns them, and that the keys reach more than one shard,
// so that the order is evidence.
//
// It is the observation, from outside a store, of which hash the store took.
// Both engines document that a walk proceeds shard by shard, and a key's shard
// is hash.Shard of its hash, so a walk whose keys arrive in non-decreasing
// order of the shard the given hash predicts is a store hashing with that
// hash, and a walk that does not is a store hashing with something else: the
// chance that a different function or a different seed sorts a few hundred
// keys into the same four groups is nil for any purpose. It is this rather than
// the descriptor's name that the route is held to, because the name is a claim
// and the order is the behaviour, and a store that took the name and kept its
// old hash is the defect this phase has shipped most often. The shard count is
// the store's own, read from its descriptor, so the check holds at the default
// as well as at a count a test chose.
func walkFollowsHash[K comparable, V any](t *testing.T, s keyed[K, V], shards, keys int, hashOf func(K) uint64) {
	t.Helper()
	last, seen, n := -1, map[int]bool{}, 0
	for k := range s.All() {
		shard := hash.Shard(hashOf(k), shards)
		if shard < last {
			t.Fatalf("the walk reached a key of shard %d after one of shard %d, so the store is not "+
				"hashing with the hasher it was given", shard, last)
		}
		last = shard
		seen[shard] = true
		n++
	}
	if n != keys {
		t.Fatalf("the walk visited %d keys of %d", n, keys)
	}
	if len(seen) < 2 {
		t.Fatalf("every key landed in one of %d shards, so the order proves nothing", shards)
	}
}

// shardCounts returns the shard counts the route tests build stores at: the
// default, which is zero in the configuration and is read back from the
// descriptor, and a small count. The default is there because a test that
// pinned a parameter would be a claim needing its own justification, and the
// small count is there because it puts many keys in each shard, so that the
// order a walk is held to is an order of groups rather than of nearly every
// key on its own.
func shardCounts() []int { return []int{0, 4} }

// shardName names a shard count for a subtest.
func shardName(shards int) string {
	if shards == 0 {
		return "default shards"
	}
	return strconv.Itoa(shards) + " shards"
}

// finaliserRoute holds one builtin integer key type to the finaliser: the
// store round-trips every key, its walk follows the finaliser's shards, and its
// description says which hash it took.
//
// The keys are the two hundred and fifty-six values K(0) to K(255), which is
// every value of the one-byte types and a dense run of the others, dense
// because that is the shape of integer key the finaliser exists for.
func finaliserRoute[K builtinInteger](t *testing.T) {
	const keys = 256
	h := hash.NewMix64HasherSeeded(0x5eed)
	for _, shards := range shardCounts() {
		cfg := generic.Config[int]{Memory: memory.Config{Shards: shards, Hasher: h}}
		t.Run(shardName(shards), func(t *testing.T) {
			bothEnginesOver[K](t, cfg, func(t *testing.T, s keyed[K, int]) {
				for i := range keys {
					if err := s.Set(K(i), i); err != nil {
						t.Fatal(err)
					}
				}
				for i := range keys {
					if got, ok := s.Get(K(i)); !ok || got != i {
						t.Fatalf("key %d returned (%d, %v)", i, got, ok)
					}
				}
				d := s.Descriptor()
				walkFollowsHash[K](t, s, d.Shards, keys, func(k K) uint64 { return h.Uint64(uint64(k)) })

				if d.Hasher != "mix64" {
					t.Errorf("the descriptor names the hasher %q, and the store hashes with the finaliser", d.Hasher)
				}
				if !strings.Contains(d.Implementation, "mix64") {
					t.Errorf("the line that reaches a log does not say the keys are hashed by the finaliser: %s",
						d.Implementation)
				}
			})
		})
	}
}

// A store given the finaliser hashes with it, for every key type the finaliser
// can read as one word.
//
// The defect this closes: the design names a finaliser for integer keys
// as criterion 3's candidate for this package, it was built, and no store
// could select it. Config.Hasher was refused outright, so the hash suite's
// integer cells measured a route no store took and the candidate could not be
// ranked. What is held is the route rather than the acceptance, from outside,
// through the shards a walk visits; walkFollowsHash says why.
//
// Every builtin integer type is listed rather than one, because the dispatch
// from a type parameter to a word is a case per type and a type left out of it
// is a key the constructor refuses; TestTheFinaliserRefusesAKeyThatIsNotOneWord
// is where that refusal is held to be right, and this is where it is held to be
// absent for the types it should be absent for.
func TestTheFinaliserHashesEveryBuiltinIntegerKey(t *testing.T) {
	t.Run("int", finaliserRoute[int])
	t.Run("int8", finaliserRoute[int8])
	t.Run("int16", finaliserRoute[int16])
	t.Run("int32", finaliserRoute[int32])
	t.Run("int64", finaliserRoute[int64])
	t.Run("uint", finaliserRoute[uint])
	t.Run("uint8", finaliserRoute[uint8])
	t.Run("uint16", finaliserRoute[uint16])
	t.Run("uint32", finaliserRoute[uint32])
	t.Run("uint64", finaliserRoute[uint64])
	t.Run("uintptr", finaliserRoute[uintptr])
}

// panicMessage returns what fn panicked with, and fails the test if it did not
// panic or panicked with something a caller cannot read.
func panicMessage(t *testing.T, fn func()) (msg string) {
	t.Helper()
	defer func() {
		p := recover()
		if p == nil {
			t.Error("the constructor built a store from a configuration it cannot honour")
			return
		}
		msg, _ = p.(string)
		if msg == "" {
			t.Errorf("the constructor panicked with %v, which a caller cannot read as a message", p)
		}
	}()
	fn()
	return ""
}

// finaliserRefusal holds one key type the finaliser cannot hash to the
// constructor's refusal: Validate, which cannot see K, accepts, and both
// constructors refuse naming the field, the hasher, the key type and the
// reason the type falls outside what one word can carry.
func finaliserRefusal[K comparable](t *testing.T, reason string) {
	cfg := generic.Config[int]{Memory: memory.Config{Hasher: hash.NewMix64Hasher()}}
	for _, forEngine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		if err := cfg.Validate(forEngine); err != nil {
			t.Errorf("Validate, which has no key type to judge by, refused the finaliser: %v", err)
		}
	}
	for _, msg := range []string{
		panicMessage(t, func() { generic.NewReadMostly[K, int](cfg) }),
		panicMessage(t, func() { generic.NewBalanced[K, int](cfg) }),
	} {
		for _, want := range []string{"Hasher", "Mix64Hasher", reflect.TypeFor[K]().String(), reason} {
			if !strings.Contains(msg, want) {
				t.Errorf("the refusal does not say %q: %s", want, msg)
			}
		}
		if !strings.Contains(msg, "hash/maphash") {
			t.Errorf("the refusal does not tell the caller what does hash such a key: %s", msg)
		}
	}
}

// The finaliser refuses a key it cannot hash, at construction, rather than
// hashing it badly.
//
// A finaliser mixes one machine word. A key that is not one could only reach
// it by being rendered as one, and this store renders nothing: a string would
// have to be hashed first by something else, a struct has more than one word,
// an interface has a dynamic type, and a float has a bit pattern that equality
// does not respect. So the constructor refuses the pairing, naming the key
// type, and Validate, which has no key type, does not. A named type over an
// integer is refused as well, and the refusal says why in different words,
// because the correction is different: the dispatch from a type parameter to a
// word matches a type by identity, and a function of a named type cannot be
// built here without unsafe or reflection, which this store uses on no read.
func TestTheFinaliserRefusesAKeyThatIsNotOneWord(t *testing.T) {
	type ident int64
	type tag uint
	type pair struct{ A, B int64 }

	t.Run("string", func(t *testing.T) { finaliserRefusal[string](t, "not an integer") })
	t.Run("bool", func(t *testing.T) { finaliserRefusal[bool](t, "not an integer") })
	t.Run("float64", func(t *testing.T) { finaliserRefusal[float64](t, "not an integer") })
	t.Run("array", func(t *testing.T) { finaliserRefusal[[8]byte](t, "not an integer") })
	t.Run("struct", func(t *testing.T) { finaliserRefusal[pair](t, "not an integer") })
	t.Run("interface", func(t *testing.T) { finaliserRefusal[any](t, "not an integer") })
	t.Run("named int64", func(t *testing.T) { finaliserRefusal[ident](t, "named type over int64") })
	t.Run("named uint", func(t *testing.T) { finaliserRefusal[tag](t, "named type over uint") })
}

// A hasher that hashes bytes alone is refused, whichever one it is, with the
// two that can hash a K named in the refusal.
//
// The interface every hasher implements is String and Bytes, and both read a
// byte image of a key that this store never forms, so the two published byte
// hashes and any hasher a caller writes are refused alike. A Maphash with no
// seed is refused too, at the door rather than at the first read, where
// hash/maphash would refuse it with a message naming no field.
func TestAHasherThatHashesBytesAloneIsRefused(t *testing.T) {
	for _, c := range []struct {
		name string
		h    memory.Hasher
		want []string
	}{
		{"xxh3", hash.NewXXH3(), []string{"hash.XXH3", "String and Bytes", "hash.Maphash", "hash.Mix64Hasher"}},
		{"wyhash", hash.NewWyHash(), []string{"hash.WyHash", "String and Bytes", "hash.Maphash", "hash.Mix64Hasher"}},
		{"the caller's own", byteHasher{}, []string{"generic_test.byteHasher", "hash.Maphash", "hash.Mix64Hasher"}},
		{"a maphash with no seed", hash.Maphash{}, []string{"hash.Maphash", "seed", "NewMaphashSeeded"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := generic.Config[int]{Memory: memory.Config{Hasher: c.h}}
			cow, striped := cfg.Validate(memory.EngineCOW), cfg.Validate(memory.EngineStriped)
			if cow == nil || striped == nil {
				t.Fatalf("a hasher with no entry point for a K was accepted: cow %v, striped %v", cow, striped)
			}
			if cow.Error() != striped.Error() {
				t.Errorf("the two engines refuse the same hasher in different words:\n%v\n%v", cow, striped)
			}
			if !errors.Is(cow, iqkvs.ErrInvalidArgument) {
				t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", cow)
			}
			for _, msg := range []string{
				cow.Error(),
				panicMessage(t, func() { generic.NewReadMostly[int64, int](cfg) }),
				panicMessage(t, func() { generic.NewBalanced[string, int](cfg) }),
			} {
				if !strings.Contains(msg, "Hasher") {
					t.Errorf("the refusal does not name the field: %s", msg)
				}
				for _, want := range c.want {
					if !strings.Contains(msg, want) {
						t.Errorf("the refusal does not say %q: %s", want, msg)
					}
				}
			}
		})
	}
}

// A Maphash a caller supplies is honoured under its own seed, and the default
// store is described as taking the same route.
//
// The seed is the whole of what a caller supplies a Maphash for: it is the
// route every store here took before there was a choice, and naming it is how
// a test or a bake-off makes the hashing reproducible. The route is held from
// outside, through the shards a walk visits, against hash.Comparable under the
// same seed, so a store that accepted the hasher and drew a seed of its own
// fails here. The default store is asked alongside, because the two are meant
// to be the same route under different seeds and the description has to say
// so; the default is not held to a walk order, since its seed is nobody's to
// predict.
func TestASeededMaphashIsHonouredUnderItsSeed(t *testing.T) {
	const keys = 256
	seed := maphash.MakeSeed()
	for _, shards := range shardCounts() {
		cfg := generic.Config[int]{Memory: memory.Config{Shards: shards, Hasher: hash.NewMaphashSeeded(seed)}}
		t.Run(shardName(shards), func(t *testing.T) {
			bothEnginesOver[int64](t, cfg, func(t *testing.T, s keyed[int64, int]) {
				for i := range keys {
					if err := s.Set(int64(i)<<40, i); err != nil {
						t.Fatal(err)
					}
				}
				d := s.Descriptor()
				walkFollowsHash[int64](t, s, d.Shards, keys, hash.Comparable[int64](seed))
				if d.Hasher != "maphash" || strings.Contains(d.Implementation, "hashed by") {
					t.Errorf("a store hashing with hash/maphash under a supplied seed is described as %q: %s",
						d.Hasher, d.Implementation)
				}
			})
		})
	}

	t.Run("default", func(t *testing.T) {
		bothEnginesOver[int64](t, generic.Config[int]{}, func(t *testing.T, s keyed[int64, int]) {
			if d := s.Descriptor(); d.Hasher != "maphash" || strings.Contains(d.Implementation, "hashed by") {
				t.Errorf("a store built without a hasher is described as %q: %s", d.Hasher, d.Implementation)
			}
		})
	})
}

// A read through the finaliser allocates nothing, hit or miss.
//
// The route this holds off is the obvious one: keep the hasher as the interface
// the configuration carries, render the key as its eight bytes and hand them to
// Bytes, which is how the bake-off reaches the byte hashes with an integer. A
// buffer handed to an interface method escapes, so that route allocates on
// every read, and it is the route a finaliser exists to avoid: the word goes to
// Uint64 as a word. A route that settled the word per read by boxing the key is
// not what this catches, because the compiler keeps a box that does not escape
// on the stack; that route costs time rather than allocation, and the campaign
// is where time is read. The keys are above two hundred and fifty-five all the
// same, on a signed type and on an unsigned one that is not a whole word, so
// that whatever a route does with the value it does with one the runtime has
// not interned.
func TestReadsThroughTheFinaliserAllocateNothing(t *testing.T) {
	cfg := generic.Config[int]{Memory: memory.Config{Hasher: hash.NewMix64Hasher()}}
	bothEnginesOver[int64](t, cfg, func(t *testing.T, s keyed[int64, int]) {
		const present, absent = int64(1) << 40, int64(1)<<40 + 1
		if err := s.Set(present, 1); err != nil {
			t.Fatal(err)
		}
		var got int
		var ok bool
		kvtest.AssertAllocs(t, 0, func() { got, ok = s.Get(present) })
		if !ok || got != 1 {
			t.Errorf("Get returned (%d, %v)", got, ok)
		}
		kvtest.AssertAllocs(t, 0, func() { got, ok = s.Get(absent) })
		if ok {
			t.Errorf("Get returned (%d, %v) for a key never written", got, ok)
		}
	})
	bothEnginesOver[uint32](t, cfg, func(t *testing.T, s keyed[uint32, int]) {
		const present = uint32(1) << 20
		if err := s.Set(present, 1); err != nil {
			t.Fatal(err)
		}
		var got int
		var ok bool
		kvtest.AssertAllocs(t, 0, func() { got, ok = s.Get(present) })
		if !ok || got != 1 {
			t.Errorf("Get returned (%d, %v)", got, ok)
		}
	})
}

var (
	descSink  generic.Descriptor
	pointSink point
	routeSink route
	boolSink  bool
)

// The number this package exists to make visible. A store is entitled to
// describe the types it was actually given, not the ones its documentation
// hopes for, and the count is what decides how collection time scales with the
// number of entries.
func TestDescriptorReportsThePointerCountForTheTypesItWasGiven(t *testing.T) {
	cases := []struct {
		name string
		desc generic.Descriptor
		want float64
	}{
		{
			"a pointer-free value under a string key",
			generic.NewReadMostly[string, point](generic.Config[point]{}).Descriptor(),
			1,
		},
		{
			"a pointer-bearing value under a string key",
			generic.NewReadMostly[string, route](generic.Config[route]{}).Descriptor(),
			3,
		},
		{
			"neither traced at all",
			generic.NewBalanced[int64, point](generic.Config[point]{}).Descriptor(),
			0,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.desc.GCPointersPerEntry != c.want {
				t.Errorf("reported %v pointers per entry, want %v: key %s, value %s",
					c.desc.GCPointersPerEntry, c.want, c.desc.Key, c.desc.Value)
			}
			if got := float64(c.desc.Key.Pointers + c.desc.Value.Pointers); got != c.desc.GCPointersPerEntry {
				t.Errorf("the entry costs %v and its two halves cost %v between them",
					c.desc.GCPointersPerEntry, got)
			}
		})
	}
}

// The implementation line is what reaches a log or a test failure, so the field
// a caller has to change has to be in it.
func TestDescriptorNamesTheOffendingField(t *testing.T) {
	s := generic.NewReadMostly[string, route](generic.Config[route]{
		Memory: memory.Config{Name: "routes"},
	})
	t.Cleanup(func() { _ = s.Close() })

	impl := s.Descriptor().Implementation
	for _, want := range []string{"routes", "read-mostly", "copy-on-write", "route.Name", "3 pointers"} {
		if !strings.Contains(impl, want) {
			t.Errorf("the implementation line does not mention %q: %s", want, impl)
		}
	}
}

// The statistics field is about values alone, which is what its documentation
// in the portable package says. A string key must not make it false, or a
// caller reading it learns something other than what they asked.
func TestPointerFreeValuesIsAboutValues(t *testing.T) {
	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	st := s.Stats()
	if !st.PointerFreeValues {
		t.Error("a pointer-free value type under a string key was reported as pointer-bearing")
	}
	if st.GCPointersPerEntry != 1 {
		t.Errorf("the entry cost is %v, and the string key alone costs one", st.GCPointersPerEntry)
	}
}

// The option exists so that a store whose entries the collector would trace
// never gets built by accident. It covers the key as well as the value, because
// a pointer-free value under a string key still costs a pointer per entry,
// which is exactly the cost the option is there to prevent.
func TestRequirePointerFreeRefusesWhatItSaysItRefuses(t *testing.T) {
	cases := []struct {
		name string
		open func()
		want string
	}{
		{
			"a pointer-bearing value",
			func() {
				generic.NewReadMostly[int64, route](generic.Config[route]{RequirePointerFree: true})
			},
			"route.Name",
		},
		{
			"a pointer-bearing key",
			func() {
				generic.NewReadMostly[string, point](generic.Config[point]{RequirePointerFree: true})
			},
			"string",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatal("a store the collector would trace was built anyway")
				}
				if msg, ok := r.(string); !ok || !strings.Contains(msg, c.want) {
					t.Errorf("the refusal does not name %q: %v", c.want, r)
				}
			}()
			c.open()
		})
	}
}

// And it builds what it should: a store neither half of whose entry is traced.
func TestRequirePointerFreeAcceptsAPointerFreeEntry(t *testing.T) {
	s := generic.NewBalanced[int64, point](generic.Config[point]{RequirePointerFree: true})
	t.Cleanup(func() { _ = s.Close() })

	if d := s.Descriptor(); d.GCPointersPerEntry != 0 {
		t.Errorf("a store that passed the pointer-free requirement reports %v pointers per entry",
			d.GCPointersPerEntry)
	}
	if err := s.Set(1, point{X: 1}); err != nil {
		t.Fatal(err)
	}
}

// The description is built once, at construction. A store that assembled its
// implementation line per call would be inviting a hot path to pay for a
// string, which is the reason this is checked rather than left to habit.
func TestDescriptionCostsNothingToRead(t *testing.T) {
	s := generic.NewReadMostly[string, route](generic.Config[route]{})
	t.Cleanup(func() { _ = s.Close() })

	kvtest.AssertAllocs(t, 0, func() { descSink = s.Descriptor() })
}

// The read path allocates nothing, hit or miss, whatever the value type is. An
// allocation here is a discrete event rather than a measurement, so there is no
// tolerance.
//
// The pointer-bearing case is the one that also proves where the reflection
// happens. The walk of K and V runs once, in the constructor; a store that
// consulted the type per operation could not read a route without allocating.
func TestReadsAllocateNothing(t *testing.T) {
	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	if err := s.Set("present", point{X: 1, Y: 2}); err != nil {
		t.Fatal(err)
	}
	t.Run("hit", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { pointSink, boolSink = s.Get("present") })
	})
	t.Run("miss", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { pointSink, boolSink = s.Get("absent") })
	})

	r := generic.NewBalanced[string, route](generic.Config[route]{})
	t.Cleanup(func() { _ = r.Close() })
	if err := r.Set("present", route{Name: "a", Hops: []string{"one"}}); err != nil {
		t.Fatal(err)
	}
	t.Run("a pointer-bearing value", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { routeSink, boolSink = r.Get("present") })
	})
}

// Stats reports the physical count and Len the visible one. Both are wired to
// something rather than left at zero, which is the failure a store with a new
// counter usually has.
func TestStatsCountWhatHappened(t *testing.T) {
	bothEngines(t, generic.Config[point]{Memory: memory.Config{Stats: memory.StatsExact}},
		func(t *testing.T, s store[point]) {
			for i := range 10 {
				if err := s.Set("k"+string(rune('a'+i)), point{X: int64(i)}); err != nil {
					t.Fatal(err)
				}
			}
			s.Get("ka")
			s.Get("nothing")
			s.Delete("kb")

			st := s.Stats()
			switch {
			case !st.ReadAccounting:
				t.Error("read accounting was asked for and not reported")
			case st.Sets != 10:
				t.Errorf("Sets is %d, want 10", st.Sets)
			case st.Deletes != 1:
				t.Errorf("Deletes is %d, want 1", st.Deletes)
			case st.Gets != 2 || st.Hits != 1 || st.Misses != 1:
				t.Errorf("reads counted as %d gets, %d hits, %d misses", st.Gets, st.Hits, st.Misses)
			case st.Entries != 9:
				t.Errorf("Entries is %d, want 9", st.Entries)
			}
			if s.Len() != 9 {
				t.Errorf("Len is %d, want 9", s.Len())
			}
		})
}

// Read accounting is off unless asked for, because counting a read means
// writing to shared memory on the path that exists not to.
func TestReadAccountingIsOffByDefault(t *testing.T) {
	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	s.Get("absent")
	st := s.Stats()
	if st.ReadAccounting || st.Gets != 0 {
		t.Errorf("reads were counted without being asked for: %+v", iqkvs.Stats{
			ReadAccounting: st.ReadAccounting, Gets: st.Gets,
		})
	}
}

// A descriptor is a report about a store, and a report its holder can edit is
// not one.
//
// The defect: the description is built once and kept on the store, and
// Descriptor returned the struct by value, so the notes' slice header was
// copied and the array behind it was not. A caller who assigned to their own
// copy changed what the store told every later caller for the rest of its life.
// The byte front end never had it, because it builds its notes and its support
// map on every call.
//
// The strategy is named because it is the one thing that gives this descriptor
// a note to write to, and tampering with an empty slice would prove nothing.
// Everything else is the default.
func TestADescriptorIsAReportItsHolderCannotWriteBackTo(t *testing.T) {
	cfg := generic.Config[int]{Memory: memory.Config{
		Expiration: memory.ExpirationConfig{Sweeper: "lazy"},
	}}
	rm := generic.NewReadMostly[string, int](cfg)
	t.Cleanup(func() { _ = rm.Close() })
	bal := generic.NewBalanced[string, int](cfg)
	t.Cleanup(func() { _ = bal.Close() })

	cases := []struct {
		name string
		desc func() generic.Descriptor
	}{
		{"read-mostly", rm.Descriptor},
		{"balanced", bal.Descriptor},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := c.desc()
			if len(d.Notes) == 0 {
				t.Fatal("the store has nothing to say, so writing to its notes proves nothing")
			}
			was := d.Notes[0]
			d.Notes[0] = "what a caller put there"

			if got := c.desc().Notes[0]; got != was {
				t.Errorf("a caller who wrote to their own copy changed what the store reports: "+
					"it now says %q", got)
			}
		})
	}
}

// And the same shape cannot arrive in a field nobody remembers this about.
//
// Every field of a descriptor is a value, so a caller who takes one takes their
// own, and the notes are the single exception the store copies out by hand. A
// slice or a map added here would be shared with every holder exactly as the
// notes once were, and it would be shared silently. This fails when one arrives
// rather than when somebody notices.
func TestNothingInADescriptorIsSharedButTheNotesItCopies(t *testing.T) {
	shared := referenceFields(reflect.TypeFor[generic.Descriptor](), "Descriptor")
	want := []string{"Descriptor.Notes"}

	if !slices.Equal(shared, want) {
		t.Errorf("a descriptor shares %v with everyone holding a copy, and the only field that "+
			"may is %v: give the new one the treatment Descriptor gives the notes", shared, want)
	}
}

// referenceFields returns the path to every part of t that a copy of a t would
// share with the original rather than own.
func referenceFields(t reflect.Type, path string) []string {
	switch t.Kind() {
	case reflect.Slice, reflect.Map, reflect.Pointer, reflect.Chan, reflect.Func,
		reflect.Interface, reflect.UnsafePointer:
		return []string{path}
	case reflect.Array:
		return referenceFields(t.Elem(), path+"[]")
	case reflect.Struct:
		var found []string
		for f := range goutil.Fields(t) {
			found = append(found, referenceFields(f.Type, path+"."+f.Name)...)
		}
		return found
	default:
		return nil
	}
}

// A removal counts what the caller could see, not what was physically there.
//
// The two answers differ on exactly one entry: one whose deadline has passed
// and which no sweep has reached. Its slot is really occupied and every
// operation says the key is not there. Delete on such a key therefore removes
// nothing anybody could observe, and Take on it returns absent to the caller's
// face, so counting either as a delete tells a caller their key set is turning
// over when what is really behind is the sweeper. The slot is still given back,
// because the slot really was taken, and the store reports that through
// Entries.
//
// The byte front end has always counted this from what could be seen. This is
// the generic one being held to the same answer, because a caller comparing the
// two counters was comparing two different questions.
//
// The clock is injected and exact so that an entry expires at the instant this
// says and not when the machine gets to it, and the interval is an hour so that
// no background pass reclaims the slot before the removal reaches it, which
// would make the two views agree by accident. Everything else is the default.
func TestARemovalCountsWhatTheCallerCouldSee(t *testing.T) {
	c := kvtest.NewClock()
	cfg := exact[int](c)
	cfg.Memory.Expiration.SweepInterval = time.Hour

	bothEngines(t, cfg, func(t *testing.T, s store[int]) {
		for _, key := range []string{"deleted", "taken"} {
			if err := s.SetTTL(key, 1, time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
		c.Advance(time.Hour)

		if _, ok := s.Get("deleted"); ok {
			t.Fatal("an expired entry was visible, so this proves nothing about the two views")
		}
		if got := s.Stats().Entries; got != 2 {
			t.Fatalf("the store holds %d slots and was given two, so nothing invisible is left "+
				"for the removals to disagree about", got)
		}

		s.Delete("deleted")
		if v, ok := s.Take("taken"); ok {
			t.Errorf("Take reported an expired entry present and returned %d", v)
		}

		if got := s.Stats().Deletes; got != 0 {
			t.Errorf("removing two entries no operation could see was counted as %d deletes, so a "+
				"caller reading the counter sees a turnover that never happened", got)
		}
		if got := s.Stats().Entries; got != 0 {
			t.Errorf("%d slots are still counted after both were removed, so the physical count "+
				"has been made to follow the visible one", got)
		}

		// And the counter still counts a removal that did remove something, so
		// that the assertion above cannot be kept by a counter nothing touches.
		if err := s.Set("live", 1); err != nil {
			t.Fatal(err)
		}
		s.Delete("live")
		if got := s.Stats().Deletes; got != 1 {
			t.Errorf("deleting a key that was there was counted as %d deletes", got)
		}
	})
}

// backstopWait is how long a test here waits for the collector, a cleanup and
// the goroutines it stops. A minute, for the reason memory's own backstop
// tests give: a passing test is done in milliseconds whatever it says, and the
// emulated s390x run needed more than ten seconds.
const backstopWait = time.Minute

// startedHere counts the goroutines this package and its clock started, by the
// function that started them, so that a goroutine the testing package starts
// or ends while this counts is not mistaken for a store's.
func startedHere() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for g := range strings.SplitSeq(string(buf), "\n\n") {
		if strings.Contains(g, "created by github.com/iqhive/iqkvs/memory/generic.") ||
			strings.Contains(g, "created by github.com/iqhive/iqkvs/internal/clock.") {
			count++
		}
	}
	return count
}

// settle lets the collector take whatever an earlier test left for it before a
// test counts, so that goroutines stopping on another test's behalf are not
// subtracted from the ones this test started.
func settle() {
	for range 3 {
		runtime.GC()
	}
	time.Sleep(10 * time.Millisecond)
}

// TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected is the parent
// package's test of the same name for this one: a store that has started its
// sweeper and its clock and then becomes unreachable is collected, and what it
// started stops. Some stores are closed before they are dropped, because a
// backstop that ran after Close would close a channel Close had already closed,
// on the runtime's cleanup goroutine, which is a crash.
func TestAStoreNobodyClosesStopsItsGoroutinesWhenCollected(t *testing.T) {
	exact := memory.Config{Expiration: memory.ExpirationConfig{ClockResolution: -1}}
	lazy := memory.Config{Expiration: memory.ExpirationConfig{Sweeper: "lazy"}}
	opens := []struct {
		name string
		open func() generic.Store[string, point]
	}{
		{"read-mostly", func() generic.Store[string, point] {
			return generic.NewReadMostly[string, point](generic.Config[point]{})
		}},
		{"balanced", func() generic.Store[string, point] {
			return generic.NewBalanced[string, point](generic.Config[point]{})
		}},
		{"an exact clock", func() generic.Store[string, point] {
			return generic.NewBalanced[string, point](generic.Config[point]{Memory: exact})
		}},
		{"a strategy that reclaims nothing", func() generic.Store[string, point] {
			return generic.NewReadMostly[string, point](generic.Config[point]{Memory: lazy})
		}},
	}

	const rounds = 10
	settle()
	before := startedHere()
	held := make([]generic.Store[string, point], 0, rounds*len(opens))
	for round := range rounds {
		for _, o := range opens {
			s := o.open()
			if err := s.(interface {
				SetTTL(string, point, time.Duration) error
			}).SetTTL("k", point{X: 1}, time.Minute); err != nil {
				t.Fatalf("%s: SetTTL: %v", o.name, err)
			}
			if round%2 == 1 {
				if err := s.Close(); err != nil {
					t.Fatalf("%s: Close: %v", o.name, err)
				}
			}
			held = append(held, s)
		}
	}
	started := startedHere() - before
	if want := rounds / 2 * len(opens); started < want {
		t.Fatalf("the stores left open started %d goroutines between them, fewer than the %d opened; the test is not exercising what it claims to", started, want)
	}

	runtime.GC()
	clear(held)
	held = nil

	left := startedHere() - before
	for deadline := time.Now().Add(backstopWait); left > 0 && time.Now().Before(deadline); {
		runtime.GC()
		time.Sleep(5 * time.Millisecond)
		left = startedHere() - before
	}
	if left > 0 {
		t.Fatalf("%d of the %d goroutines started by stores nobody closed are still running after they were collected", left, started)
	}
}

// stuckClock is a clock the test can make wait inside Now, standing for a
// program's own clock that is slow or stuck.
type stuckClock struct {
	stuck   atomic.Bool
	inside  chan struct{}
	release chan struct{}
}

func (c *stuckClock) Now() time.Time {
	if c.stuck.Load() {
		select {
		case c.inside <- struct{}{}:
		default:
		}
		<-c.release
	}
	return time.Now()
}

// stacksMention reports whether any goroutine's stack names fn, a running
// cleanup's included.
func stacksMention(fn string) bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Contains(string(buf[:n]), fn)
		}
		buf = make([]byte, 2*len(buf))
	}
}

// TestTheBackstopDoesNotWaitForTheStoresClock is the parent package's test of
// the same name for this one: a store collected while its clock goroutine is
// stuck inside the program's clock has its sweeper stopped by a cleanup that
// then returns, rather than waiting on the program's code.
func TestTheBackstopDoesNotWaitForTheStoresClock(t *testing.T) {
	clock := &stuckClock{inside: make(chan struct{}, 1), release: make(chan struct{})}
	var once sync.Once
	unstick := func() { once.Do(func() { close(clock.release) }) }
	defer unstick()
	before := startedHere()

	func() {
		// An hour between passes, so that the sweeper leaves only because
		// the cleanup told it to.
		s := generic.NewBalanced[string, point](generic.Config[point]{Memory: memory.Config{
			Clock:      clock,
			Expiration: memory.ExpirationConfig{SweepInterval: time.Hour},
		}})
		if err := s.SetTTL("k", point{X: 1}, time.Minute); err != nil {
			t.Fatalf("SetTTL: %v", err)
		}

		clock.stuck.Store(true)
		select {
		case <-clock.inside:
		case <-time.After(backstopWait):
			t.Fatal("the store's clock goroutine never called the clock")
		}
		runtime.KeepAlive(s)
	}()

	left := startedHere() - before
	for deadline := time.Now().Add(backstopWait); left > 1 && time.Now().Before(deadline); {
		runtime.GC()
		time.Sleep(5 * time.Millisecond)
		left = startedHere() - before
	}
	if left > 1 {
		t.Fatalf("%d goroutines of a store nobody closed are running after it was collected; the sweeper at least should have gone", left)
	}
	const cleanup = "iqkvs/memory/generic.background.stop"
	for deadline := time.Now().Add(backstopWait); stacksMention(cleanup); {
		if time.Now().After(deadline) {
			t.Fatal("the cleanup of a store nobody closed is still waiting for the store's clock, which is the program's code and is stuck")
		}
		time.Sleep(5 * time.Millisecond)
	}

	unstick()
	for deadline := time.Now().Add(backstopWait); startedHere() > before && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	if left := startedHere() - before; left > 0 {
		t.Fatalf("the clock goroutine of a store nobody closed was still running after its clock came back: %d left", left)
	}
}

// lastLines returns the last n lines of s.
func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}
