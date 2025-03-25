package generic

import (
	"hash/maphash"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
)

// The defaults a zero configuration takes. They are the byte engines' own,
// repeated because they are unexported there; [Config.defaults] says why that
// is the lesser evil.
const (
	// defaultShards is enough that a handful of writers rarely collide and few
	// enough that the directory stays small. Criteria 5 and 24 will
	// replace it with a calibrated value.
	defaultShards = 64
	// defaultClockResolution is how coarsely the read path tracks time.
	defaultClockResolution = time.Millisecond
	// defaultSweepInterval is how often expired entries are looked for.
	defaultSweepInterval = time.Second
	// defaultSweepBudget bounds how many entries one pass takes from one shard.
	defaultSweepBudget = 128
)

// Config configures a generic store.
//
// The zero value is usable and gives a store with no bound, no expiry
// configured, no read accounting and reference-value semantics.
type Config[V any] struct {
	// Memory is the engine configuration, shared with [memory.Config] so that
	// a program running the same workload through both does not describe it
	// twice.
	//
	// Not every field of it means anything here, and the ones that do not are
	// refused at construction rather than ignored, because a field a caller
	// set and the store never read is a belief about the store that nothing
	// will correct. Honoured: ExpectedEntries, Shards, MaxEntries, Clock,
	// Expiration, Stats, StatsSampleShift, Name, Engine when it names this
	// store's own structure, and Hasher when it is one of the two hashers
	// with an entry point for a K. Refused: MaxKeyBytes, MaxValueBytes,
	// Eviction, Admission, EvictionSeed, MaxShardEntries, OrderedScan, Writer,
	// CheckContext, WatchBuffer, every other Engine kind, and every other
	// Hasher.
	//
	// Hasher is honoured by its type, because a hasher's String and Bytes read
	// a byte image of a key and this store never forms one: a K reaches a
	// hash only through an entry point that takes a K. A nil Hasher is
	// hash/maphash's comparable hashing under a seed drawn at construction,
	// which is the default. The internal hash package's Maphash is the same
	// hashing under the seed it carries, which is how a test or a bake-off
	// makes a store's hashing reproducible. Its Mix64Hasher is the splitmix64
	// finaliser, the design's candidate for integer keys under decision
	// point 14, and it is honoured for a K that is one of the builtin integer
	// types and refused by the constructor for any other K, because a
	// finaliser mixes one machine word and a K that is not one would have to
	// be rendered as one, which is what this store never does. [Config.Validate]
	// cannot see K and accepts it; the constructors refuse it naming the key
	// type. Every other hasher, the two published byte hashes included, is
	// refused, and [Descriptor.Hasher] reports which route a store took.
	//
	// Expiration is honoured field by field, and one of its values is refused:
	// a Sweeper that reclaims of its own accord needs to be told the keys a
	// pass takes, which this store cannot tell it. [Config.Validate] says why,
	// and names the strategies that are honoured.
	//
	// Stats is honoured in every one of its modes, with the accounting the
	// byte store builds for the same mode, so that one mode means one thing
	// to a caller running one workload through both front ends: the read
	// path records through it, Stats reports from it, and the descriptor says
	// which mode and what that makes of the figures. StatsSampleShift is
	// honoured with it, as the factor the sampled counters are built at, and
	// what is wrong with a value for it is wrong whatever store is built, so
	// the byte store's shared half of the validation is what refuses one.
	//
	// That division is enumerated by hand here and in [Config.Validate], so
	// what keeps it complete is not the enumeration.
	// TestEveryFieldOfMemoryConfigIsRefusedOrDeliberatelyHonoured walks the
	// fields of [memory.Config] reflectively and requires each one to be
	// refused by [Config.Validate] or listed there as honoured with the reason,
	// so a field added to that type fails a test until somebody decides which
	// it is, rather than being accepted here in silence.
	Memory memory.Config

	// CloneValue returns a copy of a value that shares nothing with it.
	//
	// It is called on the way in, so that the store does not hold something the
	// caller can still change, and on the way out, so that the caller does not
	// receive something another reader can change. That is two calls per
	// round trip, which is why the default is none.
	//
	// The default is none, and none is the right default for exactly one
	// reason: for a pointer-free V, assignment already copies the whole value,
	// so a clone function would be a call per operation that copies what has
	// been copied already. For any other V no default can be correct. A
	// generic deep copy would have to be built from reflection, which cannot
	// write unexported fields, allocates on every operation, and would silently
	// break any program whose values are shared deliberately, such as one
	// whose payloads are interned into a side table. Only the caller knows
	// which of those they have, so only the caller can supply this.
	// [Descriptor] reports whether they did, and [DescribeType] reports whether
	// it matters.
	CloneValue func(V) V

	// RequirePointerFree refuses to construct a store whose entries the garbage
	// collector would trace.
	//
	// It covers the key type as well as the value type. A pointer-free value
	// under a string key is still one pointer traced per entry, so a check that
	// looked only at V would pass a store with exactly the cost the option
	// exists to prevent. The failure names the type and the field.
	RequirePointerFree bool
}

// Validate reports whether the configuration is usable, ignoring the key and
// value types.
//
// forEngine names the structure the configuration is destined for, by the
// engine kind that front end uses: [memory.EngineCOW] for a [ReadMostly] store
// and [memory.EngineStriped] for a [Balanced] one.
//
// It does not check [Config.RequirePointerFree], which needs the type
// parameters this method does not have. [DescribeType] answers that on its own,
// and the constructors check it. For the same reason it accepts a Hasher that
// hashes one machine word without knowing whether K is one: the constructors
// refuse that pairing, naming the key type.
//
// The order is what makes the refusals about this store rather than about the
// byte store whose configuration type this reuses. Every field this store
// cannot honour is refused here first, in this store's own words, and only what
// is left goes to [memory.Config.ValidateShared], which asks about the fields
// this store does honour and asks nothing that depends on bytes.
// [memory.Config.Validate] is not called at all: it is the byte store's door,
// and behind it are the length of a key in bytes, an image of the store, a
// managed writer, a watch and a choice between byte tables, none of which
// exists here. A caller who reached it was told their generic store's contents
// can be written out as an image, and was told to name an eviction policy for a
// table this package never builds, then told the policy selects a byte table,
// which is a loop with no way out of it.
func (c Config[V]) Validate(forEngine memory.EngineKind) error {
	// First, because it is the one field whose answer is a type rather than a
	// value, and the helper that gives it is shared with the constructor, so
	// that a configuration Validate accepts is one the constructor hashes with
	// and a hasher it refuses is refused in the same words at both doors.
	if err := hasherRefusal(c.Memory.Hasher); err != nil {
		return err
	}
	switch {
	case c.Memory.MaxKeyBytes != 0:
		return configErr("MaxKeyBytes limits the length of a byte key, and a key of type K has " +
			"the one size its type has")
	case c.Memory.MaxValueBytes != 0:
		return configErr("MaxValueBytes limits the length of a byte value, and a value of type V has " +
			"the one size its type has")
	case c.Memory.Eviction != "":
		return configErr("Eviction " + strconv.Quote(c.Memory.Eviction) +
			" selects a bounded byte table, which holds bytes rather than a V; " +
			"a store here at MaxEntries rejects rather than discarding")
	case c.Memory.Writer.QueueDepth != 0:
		return configErr("Writer.QueueDepth is set, and there is no managed writer here: " +
			"every write is applied on the calling goroutine")
	case c.Memory.Writer.WhenFull != memory.QueueBlock:
		// The other half of the writer, refused for the same reason and not
		// left to the byte store to answer. A caller who chose what happens
		// when the queue fills believes there is a queue.
		//
		// The value is formatted through the policy's own stringer, which
		// reports a value neither constant names as the number it holds. It did
		// not, and a caller who set forty-two was told their field was block:
		// the field named correctly and the value beside it the one value that
		// would have been accepted.
		return configErr("Writer.WhenFull is " + c.Memory.Writer.WhenFull.String() +
			", and there is no managed writer here and no queue to fill: " +
			"every write is applied on the calling goroutine")
	case c.Memory.Writer.Coalescing:
		// The third field of the writer, and the one whose reason is not the
		// queue. Coalescing merges writes that are already waiting together,
		// and the two places a caller hands several over at once are a managed
		// writer's queue and a batch. This store has neither: [table] offers no
		// batch, and a write applies before the call that made it returns, so
		// no write here ever waits beside another for either of them to be
		// merged into. The refusal therefore stays true whatever the byte store
		// comes to do with the same field.
		return configErr("Writer.Coalescing merges writes that are waiting together, and nothing " +
			"waits here: there is no managed writer and no batch, so every write is applied on " +
			"the calling goroutine before it returns and never waits beside another")
	case c.Memory.Front != "":
		// The selector a connection string puts where a host would go. It picks
		// between the byte store's two front ends, and this store is neither of
		// them: a generic store is constructed in Go by naming its types, which
		// is a thing no string can do, so there is no connection string here
		// for a selector to be the front of.
		return configErr("Front " + strconv.Quote(c.Memory.Front) +
			" selects one of the byte store's two front ends from a connection string, and a " +
			"store of a K and a V is built by naming its types rather than by parsing a string")
	case c.Memory.CheckContext != nil:
		return configErr("CheckContext is set, and no operation here takes a context")
	case c.Memory.WatchBuffer != 0:
		return configErr("WatchBuffer is set, and this store publishes no events to subscribe to")
	case c.Memory.Admission != "":
		// A filter is not refused because this store is generic. It is refused
		// because a filter answers whether a candidate is worth the entry it
		// would displace, and this store displaces nothing at all: at the bound
		// it refuses the write and keeps every entry it holds, so the question
		// the filter exists to answer never arises.
		return configErr("Admission is " + strconv.Quote(c.Memory.Admission) +
			", and a filter decides whether a new entry is worth the one it would displace; " +
			"this store displaces nothing, because at MaxEntries it refuses the write and keeps " +
			"everything it already holds")
	case c.Memory.EvictionSeed != 0:
		// Refused for the reason the filter is, one step further on. A seed
		// is what makes a policy's draws and a filter's sketch repeatable,
		// and this store builds neither: nothing here ever chooses a victim
		// or weighs a candidate, so there is no draw for a seed to fix. A
		// caller who set it believes their store's choices can be replayed,
		// and the only choice this store makes at its bound is to refuse.
		return configErr("EvictionSeed is " + strconv.FormatUint(c.Memory.EvictionSeed, 10) +
			", and a seed makes the draws of an eviction policy and the sketch of an admission " +
			"filter repeatable; this store builds neither, because at MaxEntries it refuses the " +
			"write and keeps everything it already holds, so there is nothing here for a seed to seed")
	case c.Memory.MaxShardEntries != 0:
		// The field sizes the segments of an extendible-hashing directory, and
		// this store's two structures index a shard with one Go map apiece.
		// There is nothing here to be given the number, and a store that took
		// it would be a bake-off row whose column moved and whose store did
		// not.
		return configErr("MaxShardEntries is " + strconv.Itoa(c.Memory.MaxShardEntries) +
			", which is the mean occupancy of an extendible-hashing directory's segments, and " +
			"each shard here is one map with no directory over it; Shards is the whole of how " +
			"this store is partitioned")
	case c.Memory.OrderedScan:
		// The refusal is about the key type rather than about the structures,
		// because it would still hold if one of them kept its keys in order. A
		// bytewise order needs a byte image of a key, and this store never
		// forms one: it hashes a K and compares two of them with ==, which is
		// all a comparable type offers and is not an ordering. So there is no
		// sequence for a walk to visit keys in, and the caller is the only
		// party that knows what order their own K has.
		return configErr("OrderedScan asks for keys in bytewise order, and a key here is a K, " +
			"which this store hashes and compares for equality and never renders as bytes; " +
			"a caller who needs an order collects from All and sorts on the one their K has")
	}

	if kind := c.Memory.Engine; kind != memory.EngineDefault && kind != forEngine {
		return configErr("Engine is " + kind.String() + ", which is one of the byte tables: " +
			"its layout holds bytes rather than a V, so this package offers " +
			forEngine.String() + " alone for this store")
	}

	// The one of the five options the bake-off sweeps that this store can
	// answer for, and the three things that are wrong with a value for it here.
	//
	// The first two stay wrong however the store is built: a name this package
	// has not got is a typo whatever is behind it, and a strategy asked for in
	// a store where nothing expires has nothing to reclaim.
	//
	// The third is about this store, and it is the reason a strategy that
	// reclaims is refused here and honoured by the byte store. What makes the
	// strategies four different things is that each is told a key and a
	// deadline as the write happens and then names the keys a pass should take;
	// the byte store carries that through engine.Engine.ExpireKeys, which
	// removes named keys from a shard. This store has no such call and cannot
	// have one on these terms: a strategy files a string, and a key here is of
	// type K, which this store hashes and compares for equality and never
	// renders as bytes. Told a shard instead of a key, incremental, wheel and
	// heap are one behaviour under three names, and a caller who chose between
	// them chose nothing while believing they had. So they are refused, and the
	// strategies that reclaim nothing are honoured exactly, because reclaiming
	// nothing needs no key.
	//
	// Which of them is which is asked of the strategy rather than written out
	// here, so a strategy added to memory/internal/expire lands on the right
	// side of this refusal on the day it lands; see [reclaimsInBackground].
	if name := c.Memory.Expiration.Sweeper; name != "" {
		switch {
		case !slices.Contains(memory.SweeperStrategies(), name):
			return configErr("Expiration.Sweeper " + strconv.Quote(name) +
				" is not one of memory.SweeperStrategies()")
		case c.Memory.Expiration.Disabled:
			return configErr("Expiration.Sweeper is " + strconv.Quote(name) +
				" but Expiration.Disabled is set, so nothing in this store expires and there is " +
				"nothing for a strategy to reclaim")
		case reclaimsInBackground(name):
			return configErr("Expiration.Sweeper is " + strconv.Quote(name) +
				", which chooses the keys a pass reclaims from the deadlines it is told on the " +
				"write path; a key here is a K, which this store hashes and compares for equality " +
				"and never renders as bytes, and a strategy files a string, so this store could " +
				"only tell one about a shard and " + strings.Join(reclaimingStrategies(), ", ") +
				" would be one behaviour under " + strconv.Itoa(len(reclaimingStrategies())) +
				" names; this store honours " + strconv.Quote("") +
				", which sweeps every shard on Expiration.SweepInterval, and " +
				strings.Join(quoted(honouredStrategies()), ", ") +
				", which reclaims nothing in the background")
		}
	}

	// What is left is the fields this store honours, where what is wrong with a
	// value is wrong whatever is built from it: a count that is negative, a
	// statistics mode that names neither constant, and a sampling shift that is
	// outside the range or beside a mode that never reads it. The refusal comes back
	// naming the memory driver, because the field
	// belongs to [memory.Config] whoever set it, and it wraps
	// [iqkvs.ErrInvalidArgument] exactly as the refusals above do.
	return c.Memory.ValidateShared()
}

// The names [Descriptor.Hasher] reports, which are the names the hash suite of
// the bake-off records its candidates under, so that a row of its tables and a
// descriptor from a store name one thing the same way.
const (
	// hasherMaphash is hash/maphash's comparable hashing, the default.
	hasherMaphash = "maphash"
	// hasherMix64 is the splitmix64 finaliser, for keys that are one word.
	hasherMix64 = "mix64"
)

// hasherRefusal reports why [memory.Config.Hasher] cannot be honoured, for the
// part of the answer that needs no key type.
//
// A hasher is honoured here by its type and by nothing else about it, because
// the interface every hasher implements is String and Bytes, and both read a
// byte image of a key that this store never forms. What can hash a K is an
// entry point that takes one, and two types in the internal hash package have
// that: Maphash, whose seed goes to hash/maphash's comparable hashing, and
// Mix64Hasher, whose Uint64 takes one machine word. A Maphash with no seed is
// refused here rather than left to the first read, where hash/maphash would
// refuse it with a message naming no field. Whether a K is one word is the
// constructor's question, asked in [keyHasher].
func hasherRefusal(h memory.Hasher) error {
	switch h := h.(type) {
	case nil:
		return nil
	case ihash.Maphash:
		if h.Seed() == (maphash.Seed{}) {
			return configErr("Hasher is a hash.Maphash with no seed, and hash/maphash refuses to hash " +
				"with one; NewMaphash draws a seed and NewMaphashSeeded takes the caller's")
		}
		return nil
	case ihash.Mix64Hasher:
		return nil
	default:
		return configErr("Hasher is a " + reflect.TypeOf(h).String() + ", which hashes a key " +
			"through String and Bytes, and a key here is a K that this store never renders as " +
			"bytes; the hashers with an entry point for a K are hash.Maphash, which is " +
			"hash/maphash's comparable hashing under the seed it carries and is what a nil " +
			"Hasher selects under a seed drawn at construction, and hash.Mix64Hasher, which " +
			"is the finaliser for a K whose type is a builtin integer")
	}
}

// keyHasher settles how a store hashes its K: the function the table hashes
// with, and the name [Descriptor.Hasher] reports.
//
// It is the half of the Hasher decision that needs the key type, which
// [Config.Validate] has not got, so the constructors ask it after Validate has
// answered for the type of the hasher. A nil Hasher takes the route this store
// has always taken, hash/maphash's comparable hashing under a fresh seed, so a
// store built without the option is built exactly as it was before the option
// existed. A default arm is kept for a hasher Validate refuses, so that a
// constructor somehow reached without it refuses rather than builds.
func keyHasher[K comparable](h memory.Hasher) (func(K) uint64, string, error) {
	switch h := h.(type) {
	case nil:
		return ihash.Comparable[K](maphash.MakeSeed()), hasherMaphash, nil
	case ihash.Maphash:
		if err := hasherRefusal(h); err != nil {
			return nil, "", err
		}
		return ihash.Comparable[K](h.Seed()), hasherMaphash, nil
	case ihash.Mix64Hasher:
		if fn, ok := mix64Route[K](h); ok {
			return fn, hasherMix64, nil
		}
		return nil, "", mix64KeyRefusal(reflect.TypeFor[K]())
	default:
		return nil, "", hasherRefusal(h)
	}
}

// word is the set of key types the finaliser can read as one machine word.
//
// It is the eleven builtin integer types exactly, without the tilde that would
// admit a named type over one of them, because [mix64Route] matches a K against
// these types by identity and a named type is a different type: a function of a
// named type cannot be built here without unsafe or reflection, and this store
// uses neither on a read. On the 64-bit platforms this module builds for, int
// and uintptr are one word like the rest.
type word interface {
	int | int8 | int16 | int32 | int64 | uint | uint8 | uint16 | uint32 | uint64 | uintptr
}

// mixWord binds the finaliser to one builtin integer type.
//
// The conversion to uint64 is what a signed type needs and what an unsigned one
// already has. Sign extension is as good as zero extension for a hash, because
// either is one-to-one on the type's range, and it is arithmetic rather than a
// reinterpretation, so it means the same thing on a big-endian machine.
func mixWord[T word](h ihash.Mix64Hasher) func(T) uint64 {
	return func(k T) uint64 { return h.Uint64(uint64(k)) }
}

// mix64Route returns the finaliser as a function of K, or false when K is not
// one of the builtin integer types.
//
// The dispatch is on the type of K's zero value, which is the one question
// about a type parameter a type switch can ask, and the function it builds is
// typed by the case it matched, so the assertion back to a function of K holds
// by construction whenever a case matched at all. It runs once, at
// construction; the function it returns is the whole of what a read pays,
// which is one indirect call carrying a seed, the same shape as the default
// route's.
func mix64Route[K comparable](h ihash.Mix64Hasher) (func(K) uint64, bool) {
	var zero K
	var fn any
	switch any(zero).(type) {
	case int:
		fn = mixWord[int](h)
	case int8:
		fn = mixWord[int8](h)
	case int16:
		fn = mixWord[int16](h)
	case int32:
		fn = mixWord[int32](h)
	case int64:
		fn = mixWord[int64](h)
	case uint:
		fn = mixWord[uint](h)
	case uint8:
		fn = mixWord[uint8](h)
	case uint16:
		fn = mixWord[uint16](h)
	case uint32:
		fn = mixWord[uint32](h)
	case uint64:
		fn = mixWord[uint64](h)
	case uintptr:
		fn = mixWord[uintptr](h)
	default:
		return nil, false
	}
	route, ok := fn.(func(K) uint64)
	return route, ok
}

// mix64KeyRefusal says why the finaliser cannot hash a key of type k, naming
// the field, the hasher and the type, and saying which of the two ways a type
// falls outside [word] this one is, because the correction differs: a type that
// is not an integer at all has no word to mix, and a named integer type has one
// that this store cannot reach without unsafe or reflection.
func mix64KeyRefusal(k reflect.Type) error {
	msg := "Hasher is a hash.Mix64Hasher, which hashes one machine word, and the key type " +
		k.String()
	switch k.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		msg += " is a named type over " + k.Kind().String() + " rather than the builtin " +
			k.Kind().String() + ": a named integer reaches the finaliser only through unsafe " +
			"or reflection, and this store uses neither on a read"
	default:
		msg += " is not an integer, so there is no word to mix"
	}
	return configErr(msg + "; a nil Hasher hashes any comparable K with hash/maphash")
}

// honouredStrategies returns the named strategies this store honours, in
// [memory.SweeperStrategies] order.
//
// It is the strategies that reclaim nothing of their own accord, which is a
// question asked of each of them rather than a list written out, for the reason
// [reclaimsInBackground] gives. The empty name is not among them because it is
// not one of these: it selects this store's own pass over every shard.
func honouredStrategies() []string {
	var honoured []string
	for _, name := range memory.SweeperStrategies() {
		if !reclaimsInBackground(name) {
			honoured = append(honoured, name)
		}
	}
	return honoured
}

// reclaimingStrategies returns the named strategies this store refuses, in the
// same order. They are the ones whose whole difference from one another is the
// keys they choose, which is what this store cannot tell them.
func reclaimingStrategies() []string {
	var reclaiming []string
	for _, name := range memory.SweeperStrategies() {
		if reclaimsInBackground(name) {
			reclaiming = append(reclaiming, name)
		}
	}
	return reclaiming
}

// quoted returns the names with quotation marks around each, so that a refusal
// reads a list of values a caller could have typed rather than a list of words.
func quoted(names []string) []string {
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = strconv.Quote(name)
	}
	return out
}

// configErr wraps a configuration mistake the way every store here reports one,
// so that a caller matching on [iqkvs.ErrInvalidArgument] catches it whichever
// store it came from.
func configErr(msg string) error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpOpen,
		Driver:    "memory/generic",
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       configError{msg},
	}
}

type configError struct{ msg string }

func (e configError) Error() string { return "memory/generic: " + e.msg }
func (e configError) Unwrap() error { return iqkvs.ErrInvalidArgument }
