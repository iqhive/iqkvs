package redis

import (
	"context"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/rediswire"
	"github.com/redis/rueidis"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// CASMode names one of the five ways Redis affords a compare-and-swap.
//
// Redis has no single command that replaces a value only if nobody changed it,
// so a driver that offers one has chosen how to build it, and the choice is
// visible to the caller: it decides what is stored, how many round trips a swap
// costs, which servers it runs on and which other capabilities survive. That is
// why it is a mode a caller selects rather than an implementation detail, and
// why criterion 34 compares the five rather than picking one here.
type CASMode uint8

// The five candidates of criterion 34.
const (
	// CASOff is no compare-and-swap at all, which is the store [Open] returns.
	CASOff CASMode = iota

	// CASEnvelope is a Lua script over the value envelope, which carries the
	// version in the value itself.
	//
	// It costs one round trip and no extra key, and it changes what is stored:
	// a value written this way is not one a plain GET reads, and INCRBY cannot
	// be applied to it. That is why a versioned store in this mode does not
	// advertise the counter.
	CASEnvelope

	// CASSidecar is a Lua script over a version key beside each value.
	//
	// The value is stored exactly as the caller gave it, so anything else
	// reading the key sees what it expects. What it costs is the second key,
	// which doubles the number of keys, has to be expired with the value and
	// is counted by DBSIZE, so a versioned store in this mode does not
	// advertise the count or the size.
	CASSidecar

	// CASFunction is the sidecar algorithm delivered as a Redis Function.
	//
	// It costs one round trip like the script and needs a deployment step: the
	// library is loaded by an operator, because loading it from a constructor
	// is provisioning and the read-only diagnostics rule forbids that. A store in this mode
	// refuses to open where the probe did not find the library.
	CASFunction

	// CASTransaction is WATCH, MULTI and EXEC, which needs no scripting and
	// runs on every server.
	//
	// It costs several round trips, a bounded retry loop and one connection
	// pinned for the length of the attempt, and it cannot span hash slots.
	CASTransaction

	// CASNative is the server's own value comparison, which exposes no
	// version.
	//
	// It is the modifier that makes SET conditional on the value already
	// there. A store in this mode has value comparison and no version token at
	// all, and it refuses to open against a server whose own command
	// documentation does not name the modifier.
	CASNative
)

// String returns the mode's name, which is what the descriptor, the mapping
// document and the benchmark identify a strategy by.
func (m CASMode) String() string {
	switch m {
	case CASOff:
		return "off"
	case CASEnvelope:
		return "envelope"
	case CASSidecar:
		return "sidecar"
	case CASFunction:
		return "function"
	case CASTransaction:
		return "transaction"
	case CASNative:
		return "native"
	default:
		return "cas-mode(" + itoa(uint64(m)) + ")"
	}
}

// itoa renders a small unsigned number without importing a formatter into a
// String method that must never allocate more than the string it returns.
func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	at := len(buf)
	for v > 0 {
		at--
		buf[at] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[at:])
}

// CASModes are the five candidates, in the order criterion 34 lists them.
//
// It is a function rather than a table because a package-level table is
// prohibited here, and it exists so that the conformance run, the contention
// generator and the benchmark drive the same five rather than three lists that
// drift apart.
func CASModes() []CASMode {
	return []CASMode{CASEnvelope, CASSidecar, CASFunction, CASTransaction, CASNative}
}

// WithCAS selects the compare-and-swap strategy [OpenCAS] builds.
//
// It has no effect on [Open], which returns a store with no compare-and-swap
// at all: the strategies change what is stored and which capabilities survive,
// so a caller asks for one by opening a different store rather than by setting
// a flag on this one.
func WithCAS(mode CASMode) Option { return func(c *Config) { c.CAS = mode } }

// WithVersioning asks for a version token, which is what turns a
// value-conditioned swap into a version-conditioned one.
//
// It is opt-in because keeping a version is what changes the representation: in
// the envelope mode the version travels inside the value, and in the other
// modes it is a second key. A caller who only needs to replace a value they
// have just read does not pay for either.
func WithVersioning() Option { return func(c *Config) { c.Versioning = true } }

// CASStore is a store whose compare-and-swap is one of criterion 34's five strategies.
//
// What it implements beyond this interface depends on the strategy, and is the
// point rather than an inconvenience: a mode that exposes no version has no
// version methods at all rather than methods that always fail, so a caller's
// type assertion is the truth. [iqkvs.CompareAndSwapper] and
// [iqkvs.VersionedReader] are present when the configuration asked for
// versioning and the mode can give it.
type CASStore interface {
	iqkvs.ManagedStore
	iqkvs.Inspector
	iqkvs.ValueCompareAndSwapper

	// Mode names which of the five strategies this store uses.
	Mode() CASMode

	// Client returns the rueidis client, which is the escape hatch section 6
	// requires. A write made through it does not go through the strategy, so
	// in a mode that keeps a version the version is not maintained for it.
	Client() rueidis.Client

	// Metrics reports what the strategy has cost so far, which is what Redis compare-and-swap
	// records beside throughput.
	Metrics() CASMetrics
}

// CASMetrics are what one strategy has cost since the store was opened.
//
// They are counted at the seam this driver owns rather than read from the
// server, because the comparison criterion 34 makes is between strategies rather than
// between deployments: round trips and stored bytes are what a strategy
// chooses, and a server's own counters would mix in everything else on it.
type CASMetrics struct {
	// RoundTrips is how many times the store waited for the server. A
	// pipelined batch that is sent and awaited once counts once, because that
	// is what the caller waits for.
	//
	// It counts the single-key and batch operations, which are what a
	// compare-and-swap is built from and what criterion 34 is about. An
	// enumeration is not counted: it is a walk whose length is the keyspace's
	// rather than the strategy's, and adding it would make the figure move
	// with what else the caller did.
	RoundTrips int64
	// ScriptReloads is how many times the server answered that it did not have
	// the script, so the source had to be sent again. It is the script cache
	// behaviour the criterion asks for, and it is zero on a warm server.
	ScriptReloads int64
	// Retries is how many attempts the strategy made beyond the first, which
	// only the transaction mode can produce.
	Retries int64
	// StoredBytes is the number of bytes this strategy has asked the server to
	// hold for the values written through it, and ValueBytes is what the
	// caller asked to store. The difference is the storage overhead, which
	// the envelope pays in the value and the sidecar pays in a second key.
	StoredBytes int64
	// ValueBytes is what the caller asked to store, in the same writes.
	ValueBytes int64
	// Writes is how many values those two counts are spread over, so that a
	// report can state the overhead per value rather than a total that grows
	// with the length of the run.
	Writes int64
}

// casCounters is the live form of [CASMetrics], shared by every store shape
// over one strategy.
type casCounters struct {
	roundTrips    atomic.Int64
	scriptReloads atomic.Int64
	retries       atomic.Int64
	storedBytes   atomic.Int64
	valueBytes    atomic.Int64
	writes        atomic.Int64
}

// snapshot reads the counters. It is not a consistent cut across all five, and
// does not need to be: each is reported on its own.
func (c *casCounters) snapshot() CASMetrics {
	return CASMetrics{
		RoundTrips:    c.roundTrips.Load(),
		ScriptReloads: c.scriptReloads.Load(),
		Retries:       c.retries.Load(),
		StoredBytes:   c.storedBytes.Load(),
		ValueBytes:    c.valueBytes.Load(),
		Writes:        c.writes.Load(),
	}
}

// trip records one wait on the server.
func (c *casCounters) trip() { c.roundTrips.Add(1) }

// stored records the bytes one write asked the server to hold.
func (c *casCounters) stored(value, overhead int) {
	c.valueBytes.Add(int64(value))
	c.storedBytes.Add(int64(value + overhead))
	c.writes.Add(1)
}

// OpenCAS opens a store whose compare-and-swap strategy is the one [WithCAS]
// names.
//
// It owns the client it builds, exactly as [Open] does, and closing the store
// closes it. The store it returns is not a [Store]: the strategies change what
// is stored and which capabilities survive, so what comes back implements the
// portable interfaces the strategy can honour and no others.
//
// It returns an error rather than a store with a disappointed capability where
// the backend cannot run the strategy: the function mode needs a library an
// operator loaded, and the native mode needs a server whose SET has the
// comparison modifier, and both are read by the probe rather than assumed.
func OpenCAS(ctx context.Context, cfg Config, opts ...Option) (CASStore, error) {
	store, err := Open(ctx, cfg, opts...)
	if err != nil {
		return nil, err
	}
	cas, err := casStoreFor(store)
	if err != nil {
		// The client was built here, so it is released here. A caller who has
		// an error and a store to close has been handed a leak.
		_ = store.Close()
		return nil, err
	}
	return cas, nil
}

// NewCAS builds a compare-and-swap store over a client the caller created and
// still owns.
//
// Probing is off by default over a borrowed client, and the function and native
// modes are refused without it, because both are claims about the server that
// this driver will not make from a default. [WithProbe] asks for the
// diagnostics anyway.
func NewCAS(ctx context.Context, client rueidis.Client, cfg Config, opts ...Option) (CASStore, error) {
	store, err := New(ctx, client, cfg, opts...)
	if err != nil {
		return nil, err
	}
	cas, err := casStoreFor(store)
	if err != nil {
		// The client is the caller's, and Close releases only what was owned,
		// so this closes the store and leaves their client open.
		_ = store.Close()
		return nil, err
	}
	return cas, nil
}

// casStoreFor builds the store shape the configuration's strategy affords.
//
// The three shapes are three Go types rather than one type with methods that
// sometimes refuse, which is the explicit-capability rule: a caller who asserts
// [iqkvs.CompareAndSwapper] against a store that exposes no version gets a
// failed assertion rather than a method that fails at the worst moment.
func casStoreFor(s *Store) (CASStore, error) {
	strategy, err := newCASStrategy(s)
	if err != nil {
		return nil, err
	}
	base := casBase{base: s, strategy: strategy, counters: strategy.counters()}
	base.desc = base.describe()

	switch {
	case !strategy.versioned():
		return &casValueStore{base}, nil
	case strategy.reserves():
		return &casSidecarStore{base}, nil
	default:
		return &casEnvelopeStore{base}, nil
	}
}

// casValueStore is the shape of a store that compares values and exposes no
// version.
//
// It stores exactly what the store from [Open] stores, so everything that store
// can do it can do: the count, the size and the counter are all here, and the
// one thing it adds is the value-conditioned swap.
type casValueStore struct{ casBase }

// Len returns the number of keys in the database, which this mode does not
// change.
func (c *casValueStore) Len(ctx context.Context) (int64, error) { return c.base.Len(ctx) }

// Bytes reports the documented unknown, as the underlying store does.
func (c *casValueStore) Bytes(ctx context.Context) (int64, error) { return c.base.Bytes(ctx) }

// Increment adds delta to the counter under key.
//
// It is here rather than in [casBase] because it is exactly the capability a
// versioned store cannot keep: this mode writes what the caller gave and keeps
// no version, so INCRBY is still the server's own arithmetic.
func (c *casValueStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	return c.base.Increment(ctx, key, delta, ttl)
}

// casEnvelopeStore is the shape of a versioned store that carries the version
// in the value.
//
// The count and the size are the database's and are unaffected by the envelope,
// so both stay. The counter does not: INCRBY against an enveloped value is a
// type error, and a counter carried through a script would be Lua arithmetic
// rather than the server's.
type casEnvelopeStore struct{ casBase }

// Len returns the number of keys in the database. The envelope adds no keys.
func (c *casEnvelopeStore) Len(ctx context.Context) (int64, error) { return c.base.Len(ctx) }

// Bytes reports the documented unknown, as the underlying store does.
func (c *casEnvelopeStore) Bytes(ctx context.Context) (int64, error) { return c.base.Bytes(ctx) }

// GetVersioned returns the value under key with the version it is at.
func (c *casEnvelopeStore) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	return c.getVersioned(ctx, key)
}

// CompareAndSwap replaces the value under key if its version is still expected.
func (c *casEnvelopeStore) CompareAndSwap(
	ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	return c.compareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes key if its version is still expected.
func (c *casEnvelopeStore) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	return c.compareAndDelete(ctx, key, expected)
}

// Revision returns the key's version as the increasing integer it is.
func (c *casEnvelopeStore) Revision(ctx context.Context, key string) (uint64, bool, error) {
	return c.revision(ctx, key)
}

// casSidecarStore is the shape of a versioned store that keeps the version in a
// second key.
//
// It has no count and no size, and the reason is the second key: DBSIZE counts
// every key in the database, including the ones this strategy writes, so a
// count taken here would be the strategy's bookkeeping added to the caller's
// data. Reporting that as the number of keys would be wrong rather than
// approximate, and the descriptor drops the capability instead.
type casSidecarStore struct{ casBase }

// GetVersioned returns the value under key with the version it is at.
func (c *casSidecarStore) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	return c.getVersioned(ctx, key)
}

// CompareAndSwap replaces the value under key if its version is still expected.
func (c *casSidecarStore) CompareAndSwap(
	ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	return c.compareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes key if its version is still expected.
func (c *casSidecarStore) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	return c.compareAndDelete(ctx, key, expected)
}

// Revision returns the key's version as the increasing integer it is.
func (c *casSidecarStore) Revision(ctx context.Context, key string) (uint64, bool, error) {
	return c.revision(ctx, key)
}

// The three shapes are stores, and each claims exactly the interfaces its
// strategy can honour. A line removed from here is a capability that stops
// being advertised, which is the only way to drop one: the descriptor is built
// from the same facts.
var (
	_ CASStore                = (*casValueStore)(nil)
	_ CASStore                = (*casEnvelopeStore)(nil)
	_ CASStore                = (*casSidecarStore)(nil)
	_ iqkvs.Sizer             = (*casValueStore)(nil)
	_ iqkvs.Counter           = (*casValueStore)(nil)
	_ iqkvs.Sizer             = (*casEnvelopeStore)(nil)
	_ iqkvs.CompareAndSwapper = (*casEnvelopeStore)(nil)
	_ iqkvs.VersionedReader   = (*casEnvelopeStore)(nil)
	_ iqkvs.CompareAndSwapper = (*casSidecarStore)(nil)
	_ iqkvs.VersionedReader   = (*casSidecarStore)(nil)
	_ iqkvs.NumericVersion    = (*casEnvelopeStore)(nil)
	_ iqkvs.NumericVersion    = (*casSidecarStore)(nil)
	_ driverutil.EscapeHatch  = (*casValueStore)(nil)
	_ driverutil.EscapeHatch  = (*casEnvelopeStore)(nil)
	_ driverutil.EscapeHatch  = (*casSidecarStore)(nil)
)

// nativeCAS is candidate (e): the server's own comparison, with no version.
//
// It is the only candidate that is one command with no program and no
// transaction, and the only one that cannot give a caller a version token: the
// modifier compares what is stored with what the caller passes, and the server
// keeps nothing else. That is the trade the descriptor states, and it is why
// this mode refuses [WithVersioning] rather than inventing a token.
type nativeCAS struct {
	base  *Store
	stats *casCounters
}

// newNativeCAS builds candidate (e). The caller has already established that
// the server has the modifier, because the probe read the server's own
// documentation of SET.
func newNativeCAS(s *Store) *nativeCAS {
	return &nativeCAS{base: s, stats: &casCounters{}}
}

func (n *nativeCAS) mode() CASMode          { return CASNative }
func (n *nativeCAS) versioned() bool        { return false }
func (n *nativeCAS) reserves() bool         { return false }
func (n *nativeCAS) counters() *casCounters { return n.stats }

// support is native: the server performs the comparison and the write as one
// command, which is what the level means.
func (n *nativeCAS) support() iqkvs.SupportLevel { return iqkvs.Native }

// native names the command a swap becomes.
func (n *nativeCAS) native() string { return "SET with IFEQ" }

// valueOverhead is nothing: the value is stored as the caller gave it.
func (n *nativeCAS) valueOverhead(int) int { return 0 }

// decode is the identity.
func (n *nativeCAS) decode(stored []byte) ([]byte, error) { return stored, nil }

// reserved is never: this candidate writes no keys of its own.
func (n *nativeCAS) reserved(string) bool { return false }

// companions are none.
func (n *nativeCAS) companions([]string) []string { return nil }

// load reads a key. The version is always zero, because this candidate keeps
// none, and no store shape built on it exposes one.
func (n *nativeCAS) load(ctx context.Context, key string) ([]byte, int64, bool, error) {
	return casLoad(ctx, n.base, repPlain, n.stats, key)
}

// store writes one key through the store's own commands.
func (n *nativeCAS) store(ctx context.Context, w casWrite) (casWritten, error) {
	return plainStore(ctx, n.base, n.stats, w)
}

// storeMany writes a batch through the store's own commands.
func (n *nativeCAS) storeMany(ctx context.Context, _ iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error {
	return plainStoreMany(ctx, n.base, n.stats, items, atomic)
}

// swap replaces a value only if the value already stored is the expected one.
//
// The reply is the whole of the answer: the server writes and answers OK when
// the comparison held, and answers nothing at all when it did not, which is the
// same nil reply a conditional SET gives. An absent key matches no value,
// including the empty one, because there is nothing to compare with.
func (n *nativeCAS) swap(ctx context.Context, r casSwap) (bool, int64, error) {
	command := n.base.client.B().Arbitrary("SET").Keys(r.key).
		Args(rueidis.BinaryString(r.value), nativeCompareToken, rueidis.BinaryString(r.expectedValue))
	switch {
	case r.expiry > 0:
		command = command.Args("PX", strconv.FormatInt(r.expiry, 10))
	case r.keepExpiry:
		command = command.Args("KEEPTTL")
	}

	n.stats.trip()
	err := n.base.client.Do(ctx, command.Build()).Error()
	switch {
	case isMiss(err):
		return false, 0, nil
	case err != nil:
		return false, 0, n.base.wrap(r.op, err, true, true)
	}
	n.stats.stored(len(r.value), 0)
	return true, 0, nil
}

// drop is never reached: a store over this candidate exposes no version, so
// nothing can ask for a delete conditioned on one. It is here because the seam
// is one interface, and it refuses rather than pretending.
func (n *nativeCAS) drop(context.Context, string, int64) (bool, error) {
	return false, nil
}

// The programs the script and function strategies run are a wire format rather
// than an implementation detail, so they live in [rediswire] where both Redis
// drivers read one copy of them. What is here is the spelling this package's
// own code uses.
//
// Why the text is shared and not only the behaviour. A server caches a program
// under the digest of its source, so two drivers whose text differed by a byte
// would be two entries in that cache for one program, and two functions
// registered under one library name: whichever driver loaded the library last
// would replace the other's programs with its own. One copy of the text is the
// only arrangement in which that cannot happen, and the digest computed beside
// it is then the same digest on both sides.

// fromWire adapts a shared program to this driver's script type.
//
// The two types are separate on purpose. What this driver carries is unexported
// and what the shared package publishes is not, and a driver that exported the
// server's script identities would be publishing something a caller could come
// to depend on.
func fromWire(s rediswire.Script) luaScript {
	return luaScript{name: s.Name, keys: s.Keys, source: s.Source, sha: s.SHA}
}

// scriptsFor returns the programs one representation needs.
func scriptsFor(rep casRepresentation) casScripts {
	w := rediswire.ScriptsFor(rep)
	return casScripts{
		set:  fromWire(w.Set),
		swap: fromWire(w.Swap),
		drop: fromWire(w.Drop),
		many: fromWire(w.Many),
	}
}

// functionLibraryName is what the library is loaded under, and what the probe
// asks the server for. It is the project's name rather than a driver's because
// both Redis drivers run the same programs.
const functionLibraryName = rediswire.FunctionLibraryName

// FunctionLibrary returns the Redis Functions library the function mode calls.
//
// An operator loads it, with FUNCTION LOAD or FUNCTION LOAD REPLACE, before a
// store in that mode will open. It is not loaded by the constructor because
// loading it is provisioning, and the read-only diagnostics rule forbids a library from changing
// a server it was merely asked to talk to.
//
// It is the same text for both Redis drivers, under the same library name, so
// an operator who has loaded it for one has loaded it for the other. That is
// deliberate: two libraries with the same functions under different names would
// be two deployments to keep in step.
func FunctionLibrary() string { return rediswire.FunctionLibrary() }

// casAnswer is what the probe learnt about one thing a strategy needs.
//
// Four values rather than two, because a server that says no, a server that
// refused to answer and a server nobody asked are three different facts: the
// first refuses the strategy, the second refuses to answer it and the third was
// never asked. Section 4's rule is that an unprobed fact is unknown, and a
// strategy built on an unknown would be a capability advertised on an
// assumption; a diagnostic an access control list denied is unknown as well,
// and the operator is owed a different sentence, because the advice that would
// fix the third case changes nothing about the second.
//
// It is an unsigned word rather than a byte because the answers are held in an
// atomic, and the narrowest atomic integer is the word.
type casAnswer uint32

const (
	// casAnswerUnknown means nothing asked, which is what a store that did not
	// probe reports.
	casAnswerUnknown casAnswer = iota
	// casAnswerYes means the server has it.
	casAnswerYes
	// casAnswerNo means the server answered and does not have it.
	casAnswerNo
	// casAnswerDenied means the diagnostic was issued and the server refused to
	// run it, which is what an access control list that does not grant the
	// command looks like.
	casAnswerDenied
)

// casReadiness is what the probe learnt for the two strategies that need
// something of the server beyond the commands every server has.
//
// The two answers are atomic because the probe is not only Open's.
// [Store.Reprobe] issues the same diagnostics again on a live store, so two
// operators calling it at once write these fields concurrently, and a plain
// field would be a data race on the one value a strategy was built from.
type casReadiness struct {
	// functionLibrary is whether this driver's function library is loaded.
	functionLibrary atomic.Uint32
	// nativeCompare is whether the server's SET has the comparison modifier.
	nativeCompare atomic.Uint32
}

// functionAnswer is what the probe last learnt about the library.
func (r *casReadiness) functionAnswer() casAnswer { return casAnswer(r.functionLibrary.Load()) }

// setFunctionAnswer records what a probe learnt about the library.
func (r *casReadiness) setFunctionAnswer(a casAnswer) { r.functionLibrary.Store(uint32(a)) }

// compareAnswer is what the probe last learnt about the SET modifier.
func (r *casReadiness) compareAnswer() casAnswer { return casAnswer(r.nativeCompare.Load()) }

// setCompareAnswer records what a probe learnt about the SET modifier.
func (r *casReadiness) setCompareAnswer(a casAnswer) { r.nativeCompare.Store(uint32(a)) }

// The names the probe reports its two compare-and-swap answers under.
const (
	settingFunctionLibrary = "iqkvs-cas-function-library"
	settingNativeCompare   = "iqkvs-cas-native-compare"
)

// casDiagnostics are the read-only commands the selected strategy needs.
//
// They are issued only for the mode that needs them, because a diagnostic is a
// command on somebody's server and a driver has no business reading the command
// documentation of a store that will never use it. They run inside the same
// bounded check as the rest of section 4's diagnostics, which is the one
// check a constructor is allowed.
func (s *Store) casDiagnostics() []driverutil.Diagnostic {
	switch s.cfg.CAS {
	case CASFunction:
		return []driverutil.Diagnostic{{
			Name: "FUNCTION LIST LIBRARYNAME " + functionLibraryName,
			Run:  s.probeFunctionLibrary,
		}}
	case CASNative:
		return []driverutil.Diagnostic{{
			Name: "COMMAND DOCS SET",
			Run:  s.probeNativeCompare,
		}}
	default:
		return nil
	}
}

// probeFunctionLibrary reports whether this driver's function library is loaded.
//
// A library nobody loaded is the ordinary state of a server, and it is why the
// function mode is the one that costs a deployment step: loading it here would
// be provisioning, which the read-only diagnostics rule forbids, so the driver reads and refuses
// rather than writing and carrying on.
func (s *Store) probeFunctionLibrary(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
	result := s.client.Do(ctx, s.client.B().FunctionList().Libraryname(functionLibraryName).Build())
	if err := result.Error(); err != nil {
		if deniedByServer(err) {
			// A server without the command has no functions, which is an
			// answer; an access control list that refuses it has not answered.
			// Both leave the capability unclaimed, and only one is worth an
			// operator's attention.
			if commandAbsent(err) {
				s.casProbe.setFunctionAnswer(casAnswerNo)
				return map[string]string{settingFunctionLibrary: "unavailable"}, nil
			}
			s.casProbe.setFunctionAnswer(casAnswerDenied)
			return map[string]string{settingFunctionLibrary: "denied"},
				driverutil.Denied("FUNCTION LIST LIBRARYNAME "+functionLibraryName, s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}
	libraries, err := result.ToArray()
	if err != nil {
		return map[string]string{settingFunctionLibrary: "unknown"}, s.cfg.scrub(err)
	}
	if len(libraries) == 0 {
		s.casProbe.setFunctionAnswer(casAnswerNo)
		return map[string]string{settingFunctionLibrary: "not loaded"}, nil
	}
	s.casProbe.setFunctionAnswer(casAnswerYes)
	return map[string]string{settingFunctionLibrary: "loaded"}, nil
}

// probeNativeCompare reports whether this server's SET compares values.
//
// It reads the server's own documentation of the command rather than its
// version number, because the version a server reports is a fact about a build
// and the modifier is a fact about the command: a fork, a proxy and a managed
// service can each carry one without the other, and this driver has to know
// which commands it may send rather than which release notes to believe.
func (s *Store) probeNativeCompare(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
	result := s.client.Do(ctx, s.client.B().CommandDocs().CommandName("SET").Build())
	if err := result.Error(); err != nil {
		if deniedByServer(err) {
			s.casProbe.setCompareAnswer(casAnswerDenied)
			return map[string]string{settingNativeCompare: "denied"},
				driverutil.Denied("COMMAND DOCS SET", s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}
	documentation, err := result.ToAny()
	if err != nil {
		return map[string]string{settingNativeCompare: "unknown"}, s.cfg.scrub(err)
	}
	if namesToken(documentation, nativeCompareToken, 0) {
		s.casProbe.setCompareAnswer(casAnswerYes)
		return map[string]string{settingNativeCompare: "available"}, nil
	}
	s.casProbe.setCompareAnswer(casAnswerNo)
	return map[string]string{settingNativeCompare: "unavailable"}, nil
}

// nativeCompareToken is the modifier that makes SET compare the value already
// stored, which is the whole of the native strategy.
const nativeCompareToken = "IFEQ"

// namesToken reports whether a decoded reply mentions a token anywhere in it.
//
// The reply is a nested description of a command's arguments whose shape has
// changed between server versions and differs between forks, so this looks for
// the token rather than walking a structure that the next release may rename.
// The depth is bounded because the reply comes from the server and a driver
// that recursed as far as a server told it to would be a stack overflow waiting
// for a hostile one.
func namesToken(value any, token string, depth int) bool {
	if depth > 8 {
		return false
	}
	switch v := value.(type) {
	case string:
		return strings.EqualFold(v, token)
	case []any:
		for _, item := range v {
			if namesToken(item, token, depth+1) {
				return true
			}
		}
	case map[string]any:
		for name, item := range v {
			if strings.EqualFold(name, token) || namesToken(item, token, depth+1) {
				return true
			}
		}
	}
	return false
}

// casStrategy is the internal seam criterion 34's five candidates sit behind.
//
// Everything above it is written once: the store shapes call these methods and
// know nothing about scripts, functions, transactions or modifiers. That is
// what makes the comparison fair, because a defect in the code above is a
// defect all five share and a difference between two rows of the benchmark is a
// difference between the strategies rather than between two adapters somebody
// wrote on different days.
//
// The methods that read and write a whole value are here rather than in the
// store because a strategy that keeps a version has to maintain it on every
// write, including the writes that are nothing to do with a swap. A plain Set
// that left the version alone would report a version that no longer describes
// the value, which is worse than having no version at all.
type casStrategy interface {
	// mode names which of the five candidates this is.
	mode() CASMode

	// versioned reports whether this strategy exposes a version token.
	versioned() bool

	// reserves reports whether the strategy keeps a key of its own beside each
	// of the caller's, which is what makes an enumeration filter and a count
	// impossible.
	reserves() bool

	// counters are the metrics this strategy accumulates.
	counters() *casCounters

	// support is how well the compare-and-swap is performed, which is the
	// level the descriptor publishes for the capability.
	support() iqkvs.SupportLevel

	// native names the commands one swap becomes, for the mapping document.
	native() string

	// valueOverhead is how many bytes the strategy adds to a value of n bytes
	// in the value itself, which the envelope pays and the others do not.
	valueOverhead(n int) int

	// decode turns what the server holds into what the caller stored.
	decode(stored []byte) ([]byte, error)

	// reserved reports whether a key is one this strategy keeps for itself, so
	// that an enumeration does not yield it to the caller.
	reserved(key string) bool

	// companions returns the keys this strategy keeps beside the given ones,
	// so that a delete removes both and an indivisible delete still holds
	// within one hash slot.
	companions(keys []string) []string

	// load reads one key: the value as the caller stored it, and the version
	// it is at.
	load(ctx context.Context, key string) (value []byte, version int64, found bool, err error)

	// store writes one key under the condition the caller asked for.
	store(ctx context.Context, w casWrite) (casWritten, error)

	// storeMany writes several keys, indivisibly when the caller asked for it.
	storeMany(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error

	// swap replaces a value when the condition on its current state holds.
	swap(ctx context.Context, r casSwap) (applied bool, next int64, err error)

	// drop removes a key when its version is still the expected one.
	drop(ctx context.Context, key string, expected int64) (bool, error)
}

// casCondition is the condition a write carries, which is Redis's NX and XX and
// neither.
type casCondition uint8

const (
	// casAny writes whatever is there.
	casAny casCondition = iota
	// casAbsent writes only if the key is absent, which is Create.
	casAbsent
	// casPresent writes only if the key is present, which is Replace.
	casPresent
)

// argument is the token the scripts read the condition from. It is a word
// rather than a number so that a script reading it is legible beside the SET
// modifier it stands for.
func (c casCondition) argument() string {
	switch c {
	case casAbsent:
		return "NX"
	case casPresent:
		return "XX"
	default:
		return ""
	}
}

// casWrite is one write through a strategy.
type casWrite struct {
	// op is the portable operation the caller made, so that an error names it.
	op iqkvs.Operation
	// key and value are the caller's.
	key   string
	value []byte
	// cond is the condition on the key's existence.
	cond casCondition
	// expiry is the write's expiry in whole milliseconds, and keepExpiry asks
	// for the key's own to be left alone. They are exclusive: a write cannot
	// both set an expiry and keep the previous one.
	expiry     int64
	keepExpiry bool
	// wantPrevious asks for the value that was there, which is Swap.
	wantPrevious bool
}

// casWritten is what one write did.
type casWritten struct {
	// applied is false when the condition did not hold, which is an outcome
	// rather than a failure.
	applied bool
	// version is what the key is at after the write, for a strategy that keeps
	// one.
	version int64
	// previous is the value that was there, when the write asked for it.
	previous    []byte
	hadPrevious bool
}

// casSwap is one compare-and-swap.
//
// The two conditions are one type because every strategy performs them the same
// way apart from what it compares, and separating them would be two code paths
// where one of them is exercised half as often.
type casSwap struct {
	op  iqkvs.Operation
	key string
	// byValue selects the comparison: the value the caller last saw, or the
	// version they read it at.
	byValue bool
	// expectedValue is the value the caller expects, when byValue is set.
	expectedValue []byte
	// expectedVersion is the version the caller expects otherwise. Zero means
	// the caller expects the key to be absent.
	expectedVersion int64
	// value is what to write.
	value      []byte
	expiry     int64
	keepExpiry bool
}

// The version key the sidecar representation keeps beside a caller's key is a
// wire format rather than an implementation detail, so its name is computed in
// [rediswire] where both Redis drivers read one copy of the rule. A store
// written through one driver is readable through the other only if both compute
// the same name for it, and a name computed twice is a name that drifts.

// companionKey is the version key kept beside a caller's key.
func companionKey(key string) string { return rediswire.CompanionKey(key) }

// isCompanionKey reports whether a key is one the sidecar strategy wrote, which
// an enumeration filters on.
func isCompanionKey(key string) bool { return rediswire.IsCompanionKey(key) }

// companionInSlot reports whether a key's version key lands in the key's own
// hash slot, which is what a program reading both needs.
func companionInSlot(key string) bool { return rediswire.CompanionInSlot(key) }

// maxKeyWithCompanion is the longest key whose version key the server would
// still accept, which is what the published key limit becomes in the sidecar
// strategy.
func maxKeyWithCompanion(serverLimit int) int { return rediswire.MaxKeyWithCompanion(serverLimit) }

// casVersion renders a version as the portable token.
//
// The token is this driver's name and the version in decimal, and it carries no
// identifier of the store instance. That is deliberate: the version lives on the
// server rather than in this process, so two stores against one server are the
// same store as far as a key is concerned, and a token that refused to travel
// between them would refuse a case that is correct.
func casVersion(version int64) iqkvs.Version {
	if version <= 0 {
		return iqkvs.Version{}
	}
	return iqkvs.Version{Driver: driverName, Token: []byte(strconv.FormatInt(version, 10))}
}

// casVersionNumber reads a token a caller handed back.
//
// The zero version is zero, which is what a caller passes to mean that they
// expect the key not to exist. Anything that is not one of this driver's tokens
// is [iqkvs.ErrInvalidVersion] rather than a mismatch, because a token from
// somewhere else has no meaning here and a swap that quietly failed would look
// like a lost race.
func casVersionNumber(op iqkvs.Operation, v iqkvs.Version) (int64, error) {
	if v.IsZero() {
		return 0, nil
	}
	if v.Driver != driverName {
		return 0, driverutil.Invalid(op, driverName,
			fmt.Errorf("%w: the token was issued by another driver", iqkvs.ErrInvalidVersion))
	}
	version, err := strconv.ParseInt(string(v.Token), 10, 64)
	if err != nil || version < 0 {
		return 0, driverutil.Invalid(op, driverName,
			fmt.Errorf("%w: the token is not one this driver issued", iqkvs.ErrInvalidVersion))
	}
	return version, nil
}

// The refusals the compare-and-swap modes make by name.
//
// Each of them is a strategy this backend cannot run rather than a mistake in
// the call, which is why they name what the server would have to have.
var (
	errCASNotSelected = fmt.Errorf(
		"%w: redis: OpenCAS needs a strategy; pass redis.WithCAS with one of the five modes, or use redis.Open for a store with no compare-and-swap",
		iqkvs.ErrInvalidArgument)
	errNativeHasNoVersion = fmt.Errorf(
		"%w: redis: the native mode compares values and exposes no version, so it cannot be opened with redis.WithVersioning; the script, function and transaction modes keep a version",
		iqkvs.ErrInvalidArgument)
	errFunctionLibraryMissing = fmt.Errorf(
		"%w: redis: the function mode needs the library loaded on the server, and the probe did not find it; an operator loads it with FUNCTION LOAD from redis.FunctionLibrary, because loading it from a constructor would be provisioning",
		iqkvs.ErrUnsupported)
	errFunctionLibraryUnknown = fmt.Errorf(
		"%w: redis: the function mode needs the probe to confirm the library, and this store did not probe; pass redis.WithProbe(true), or choose a mode that needs nothing deployed",
		iqkvs.ErrUnsupported)
	errFunctionLibraryDenied = fmt.Errorf(
		"%w: redis: the function mode needs FUNCTION LIST to confirm the library, the probe issued it and this server refused it, so this driver cannot tell a library that is loaded from one that is not; grant this connection permission to run FUNCTION LIST, or choose a mode that needs nothing deployed",
		iqkvs.ErrUnsupported)
	errNativeCompareMissing = fmt.Errorf(
		"%w: redis: the native mode needs a server whose SET has the IFEQ modifier, and this server's own command documentation does not name it",
		iqkvs.ErrUnsupported)
	errNativeCompareUnknown = fmt.Errorf(
		"%w: redis: the native mode needs the probe to read the server's command documentation, and this store did not probe; pass redis.WithProbe(true), or choose a mode that runs on every server",
		iqkvs.ErrUnsupported)
	errNativeCompareDenied = fmt.Errorf(
		"%w: redis: the native mode needs COMMAND DOCS SET to read the server's own documentation of the command, the probe issued it and this server refused it, so this driver cannot tell a SET that compares from one that does not; grant this connection permission to run COMMAND DOCS, or choose a mode that runs on every server",
		iqkvs.ErrUnsupported)
	errAttemptsExhausted = fmt.Errorf(
		"%w: redis: the watched transaction was discarded on every attempt, so another client is changing this key between the read and the write of every attempt",
		iqkvs.ErrConflict)
	errKeyInReservedSpace = fmt.Errorf(
		"%w: redis: this key is in the space this mode keeps its version keys in, so a value written under it would be overwritten by this driver's own bookkeeping and would be yielded by no enumeration; choose a key that does not carry this driver's marker, or choose the envelope mode, which reserves no keys",
		iqkvs.ErrInvalidArgument)
	errKeyHasNoSlotForItsVersion = fmt.Errorf(
		"%w: redis: this key has no hash tag and its own braces do not form one, so the version key that goes beside it would be on another node of the cluster; give the key a {tag}, or choose the envelope mode, which keeps the version in the value",
		iqkvs.ErrInvalidArgument)
	errForeignFunctionReply = fmt.Errorf(
		"%w: redis: the server answered a compare-and-swap with a reply this driver cannot read, so the strategy's script and the server's idea of it differ",
		iqkvs.ErrCorrupt)
)

// newCASStrategy builds the strategy the configuration selects, or refuses.
//
// The refusals are the point of doing it here. A mode whose backend cannot run
// it is an error at construction rather than a capability that is advertised
// and then fails, which is the defect three rounds of review found in the
// driver this one is written beside.
func newCASStrategy(s *Store) (casStrategy, error) {
	mode := s.cfg.CAS
	versioning := s.cfg.Versioning
	switch mode {
	case CASOff:
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errCASNotSelected,
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	case CASNative:
		if versioning {
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errNativeHasNoVersion,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		switch s.casProbe.compareAnswer() {
		case casAnswerYes:
			return newNativeCAS(s), nil
		case casAnswerNo:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errNativeCompareMissing,
				driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
		case casAnswerDenied:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errNativeCompareDenied,
				driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
		case casAnswerUnknown:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errNativeCompareUnknown,
				driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
		}
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errNativeCompareUnknown,
			driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
	case CASFunction:
		switch s.casProbe.functionAnswer() {
		case casAnswerYes:
			return newScriptCAS(s, mode, versioning), nil
		case casAnswerNo:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errFunctionLibraryMissing,
				driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
		case casAnswerDenied:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errFunctionLibraryDenied,
				driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
		case casAnswerUnknown:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errFunctionLibraryUnknown,
				driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
		}
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errFunctionLibraryUnknown,
			driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
	case CASEnvelope, CASSidecar:
		return newScriptCAS(s, mode, versioning), nil
	case CASTransaction:
		return newWatchCAS(s, versioning), nil
	default:
		return nil, driverutil.InvalidConfig(driverName, "CAS",
			"is not one of the five strategies; the modes are the constants of redis.CASMode")
	}
}
