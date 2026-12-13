package redis

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// casRepresentation is what a strategy stores for one key.
//
// It is separate from the mechanism that runs the comparison because the two
// are independent: the same sidecar representation is reached by a script and
// by a function, and the same plain representation is reached by a script, by a
// watched transaction and by the server's own modifier. Writing them as one
// axis would be five implementations of one algorithm.
//
// It is an alias for the shared package's type rather than a type of its own,
// because the representation decides the bytes on the server and both Redis
// drivers have to name the same three.
type casRepresentation = rediswire.Representation

const (
	// repPlain stores the caller's bytes and keeps no version. It is what
	// every mode uses when the caller did not ask for versioning.
	repPlain = rediswire.RepPlain
	// repEnvelope stores the version in front of the caller's bytes.
	repEnvelope = rediswire.RepEnvelope
	// repSidecar stores the caller's bytes unchanged and the version in a key
	// beside them.
	repSidecar = rediswire.RepSidecar
)

// luaScript is one program, the number of keys it takes and the identity the
// server caches it under.
//
// The key count is part of the script rather than of the call site because it
// is what separates keys from arguments on the wire: a script invoked with the
// wrong count reads a key as an argument, which in a cluster also means the
// command reaches the wrong node. A test holds every call to the count declared
// here.
//
// The program itself and its digest come from [rediswire]; this type is how
// they are carried inside this driver.
type luaScript struct {
	// name is what the function is registered as in the library, and what an
	// error names.
	name string
	// keys is how many keys the script takes, or [variableKeys] for a script
	// whose key count is the batch's size.
	keys int
	// source is the program. Everything it reads comes from KEYS and ARGV, and
	// nothing in it is built by concatenating a command name, which the telemetry contract
	// makes a control rather than a style.
	source string
	// sha is the identity EVALSHA asks for, computed once beside the source so
	// that the steady state of a call is one round trip.
	sha string
}

// variableKeys marks a script whose key count is the size of the batch it is
// given rather than a constant.
const variableKeys = rediswire.VariableKeys

// casScripts are the four programs one representation needs.
type casScripts struct {
	// set writes a value and maintains the version.
	set luaScript
	// swap writes a value only if the version or the value is the expected
	// one.
	swap luaScript
	// drop removes a key only if the version is the expected one.
	drop luaScript
	// many writes several values in one command, which is what an indivisible
	// batch becomes.
	many luaScript
}

// all returns the programs this representation has, so that a test can walk
// them without naming each.
//
// A representation that keeps no version has one program and three zero values
// beside it, and those are skipped rather than checked: there is no program to
// hold to anything.
func (c casScripts) all() []luaScript {
	out := make([]luaScript, 0, 4)
	for _, script := range []luaScript{c.set, c.swap, c.drop, c.many} {
		if script.name != "" {
			out = append(out, script)
		}
	}
	return out
}

// scriptCAS is the strategy behind candidates (a), (b) and (c).
//
// The three differ in two fields and nothing else: which representation they
// keep, and whether the program is reached by its hash or by its name. That is
// what makes the comparison between them a comparison rather than an anecdote.
type scriptCAS struct {
	base    *Store
	selects CASMode
	rep     casRepresentation
	// asFunction sends FCALL rather than EVALSHA, which is candidate (c). The
	// program is the same text either way, because the library is built from
	// these sources.
	asFunction bool
	scripts    casScripts
	stats      *casCounters
}

// newScriptCAS builds candidate (a), (b) or (c).
func newScriptCAS(s *Store, mode CASMode, versioning bool) *scriptCAS {
	rep := repPlain
	switch {
	case !versioning:
		rep = repPlain
	case mode == CASEnvelope:
		rep = repEnvelope
	default:
		rep = repSidecar
	}
	return &scriptCAS{
		base:       s,
		selects:    mode,
		rep:        rep,
		asFunction: mode == CASFunction,
		scripts:    scriptsFor(rep),
		stats:      &casCounters{},
	}
}

func (s *scriptCAS) mode() CASMode          { return s.selects }
func (s *scriptCAS) versioned() bool        { return s.rep != repPlain }
func (s *scriptCAS) reserves() bool         { return s.rep == repSidecar }
func (s *scriptCAS) counters() *casCounters { return s.stats }
func (s *scriptCAS) support() iqkvs.SupportLevel {
	// A server-side program is what the support level calls emulated-strong: it
	// is composed from several commands and keeps the indivisibility of one,
	// because the server runs the whole of it before anything else.
	return iqkvs.EmulatedStrong
}

// native names the commands a swap becomes, which is the mapping document's
// column no toolkit can check.
func (s *scriptCAS) native() string {
	switch {
	case s.asFunction && s.rep == repSidecar:
		return "FCALL over the value and the version key beside it"
	case s.asFunction:
		return "FCALL comparing the value already stored"
	case s.rep == repEnvelope:
		return "EVALSHA over the value envelope, and EVAL when the server's script cache has lost it"
	case s.rep == repSidecar:
		return "EVALSHA over the value and the version key beside it, and EVAL when the server's script cache has lost it"
	default:
		return "EVALSHA comparing the value already stored, and EVAL when the server's script cache has lost it"
	}
}

// valueOverhead is what the envelope adds to the published value limit.
//
// A value that fits the server exactly does not fit it with a version in front
// of it, so the limit this store publishes is the server's own limit less the
// widest envelope, and a caller is refused here rather than by the server.
func (s *scriptCAS) valueOverhead(int) int {
	if s.rep == repEnvelope {
		return envelopeOverheadBound
	}
	return 0
}

// decode turns what the server holds into what the caller stored.
func (s *scriptCAS) decode(stored []byte) ([]byte, error) {
	if s.rep != repEnvelope {
		return stored, nil
	}
	payload, _ := decodeEnvelope(stored)
	// A value another client wrote is handed back as it is rather than
	// refused: this store shares its keyspace, and a read that failed on
	// somebody else's value would turn their write into this store's outage.
	return payload, nil
}

// reserved reports a key this strategy keeps for itself.
func (s *scriptCAS) reserved(key string) bool {
	return s.rep == repSidecar && isCompanionKey(key)
}

// companions returns the version keys kept beside these keys.
func (s *scriptCAS) companions(keys []string) []string {
	if s.rep != repSidecar {
		return nil
	}
	out := make([]string, len(keys))
	for i, key := range keys {
		out[i] = companionKey(key)
	}
	return out
}

// keysFor is the key list one call passes through KEYS.
func (s *scriptCAS) keysFor(key string) []string {
	if s.rep == repSidecar {
		return []string{key, companionKey(key)}
	}
	return []string{key}
}

// load reads a key and the version it is at.
func (s *scriptCAS) load(ctx context.Context, key string) ([]byte, int64, bool, error) {
	return casLoad(ctx, s.base, s.rep, s.stats, key)
}

// casLoad reads a key and its version for whichever representation a strategy
// keeps.
//
// It is one function rather than one per strategy because reading is where the
// representation is the whole of the difference: the envelope is in the value,
// the sidecar is in a second key, and a mode with no version reads the key and
// reports none. Two strategies that read the same representation differently
// would be a difference the benchmark attributed to the mechanism.
func casLoad(
	ctx context.Context, store *Store, rep casRepresentation, stats *casCounters, key string,
) ([]byte, int64, bool, error) {
	switch rep {
	case repSidecar:
		// One MGET rather than two GETs: the version key carries the caller's
		// key's hash tag, so both are on one node and one command answers
		// both. Reading them separately would also let a write land between
		// them and report a version that does not describe the value.
		stats.trip()
		values, found, errs, err := store.mget(ctx, iqkvs.OpGet, []string{key, companionKey(key)})
		if err != nil {
			return nil, 0, false, err
		}
		// One key was asked for, so this is one failure and not a batch error,
		// whose positions would count the version key as an item.
		for _, err := range errs {
			if err != nil {
				return nil, 0, false, err
			}
		}
		if !found[0] {
			return nil, 0, false, nil
		}
		version := int64(versionForeign)
		if found[1] {
			if parsed, parseErr := strconv.ParseInt(values[1], 10, 64); parseErr == nil && parsed > 0 {
				version = parsed
			}
		}
		return []byte(values[0]), version, true, nil
	case repEnvelope:
		stats.trip()
		stored, found, err := store.Get(ctx, key)
		if err != nil || !found {
			return nil, 0, found, err
		}
		payload, version := decodeEnvelope(stored)
		return payload, version, true, nil
	default:
		stats.trip()
		value, found, err := store.Get(ctx, key)
		return value, 0, found, err
	}
}

// store writes one key, maintaining the version where there is one.
func (s *scriptCAS) store(ctx context.Context, w casWrite) (casWritten, error) {
	if s.rep == repPlain {
		return plainStore(ctx, s.base, s.stats, w)
	}
	keys := s.keysFor(w.key)
	args := []string{
		rueidis.BinaryString(w.value),
		expiryArgument(w.expiry, w.keepExpiry),
		w.cond.argument(),
		boolArgument(w.wantPrevious),
	}
	result, err := s.call(ctx, w.op, s.scripts.set, keys, args)
	if err != nil {
		return casWritten{}, err
	}
	written, err := s.readWritten(w.op, result)
	if err != nil {
		return casWritten{}, err
	}
	if written.applied {
		s.stats.stored(len(w.value), s.overheadFor(w.key, written.version))
	}
	return written, nil
}

// storeMany writes several keys in one command per group of keys one node owns.
func (s *scriptCAS) storeMany(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error {
	if s.rep == repPlain {
		return plainStoreMany(ctx, s.base, s.stats, items, atomic)
	}
	groups := [][]int{}
	switch {
	case atomic:
		// An indivisible batch is one command however large it is, because two
		// commands that are each indivisible are not one batch that is. The
		// caller has already been held to one hash slot.
		positions := make([]int, len(items))
		for i := range items {
			positions[i] = i
		}
		groups = append(groups, positions)
	default:
		keys := make([]string, len(items))
		for i, item := range items {
			keys[i] = item.Key
		}
		groups = s.base.groupBySlot(keys)
	}

	built := make([]scriptArguments, 0, len(groups))
	commands := make([]rueidis.Completed, 0, len(groups))
	for _, group := range groups {
		keys := make([]string, 0, len(group)*2)
		args := make([]string, 0, len(group)*2)
		for _, at := range group {
			keys = append(keys, s.keysFor(items[at].Key)...)
			millis, _ := expiryFor(op, items[at].TTL, false)
			args = append(args, rueidis.BinaryString(items[at].Value), expiryArgument(millis, false))
		}
		// The keys and the arguments are kept beside the command because a
		// built command cannot be read back, and the recovery from a server
		// that has forgotten the program has to send exactly the same ones.
		built = append(built, scriptArguments{keys: keys, args: args})
		commands = append(commands, s.build(s.scripts.many, keys, args))
	}

	s.stats.trip()
	replies := s.base.client.DoMulti(ctx, commands...)
	if len(replies) != len(commands) {
		return s.base.misaligned(op)
	}
	errs := make([]error, len(items))
	for i, reply := range replies {
		err := reply.Error()
		if err != nil && isNoScript(err) {
			// The server's script cache has lost the program, which happens
			// after SCRIPT FLUSH and after a restart. The source goes again
			// with the same keys and arguments, which is the recovery the
			// hash-cached form exists to make rare rather than impossible.
			s.stats.scriptReloads.Add(1)
			reply = s.base.client.Do(ctx, s.buildSourceWith(s.scripts.many, built[i].keys, built[i].args))
			err = reply.Error()
		}
		if err != nil {
			wrapped := s.base.wrap(op, err, true, true)
			for _, at := range groups[i] {
				errs[at] = wrapped
			}
			continue
		}
		for _, at := range groups[i] {
			s.stats.stored(len(items[at].Value), s.overheadFor(items[at].Key, firstVersionBound))
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// swap replaces a value when the condition on its current state holds.
func (s *scriptCAS) swap(ctx context.Context, r casSwap) (bool, int64, error) {
	if s.rep == repPlain {
		return s.swapPlain(ctx, r)
	}
	expected := strconv.FormatInt(r.expectedVersion, 10)
	comparison := "ver"
	if r.byValue {
		comparison, expected = "val", rueidis.BinaryString(r.expectedValue)
	}
	args := []string{
		comparison,
		expected,
		rueidis.BinaryString(r.value),
		expiryArgument(r.expiry, r.keepExpiry),
	}
	result, err := s.call(ctx, r.op, s.scripts.swap, s.keysFor(r.key), args)
	if err != nil {
		return false, 0, err
	}
	written, err := s.readWritten(r.op, result)
	if err != nil {
		return false, 0, err
	}
	if written.applied {
		s.stats.stored(len(r.value), s.overheadFor(r.key, written.version))
	}
	return written.applied, written.version, nil
}

// swapPlain is the value comparison when no version is kept, which is one
// program comparing what is stored with what the caller last saw.
func (s *scriptCAS) swapPlain(ctx context.Context, r casSwap) (bool, int64, error) {
	args := []string{
		rueidis.BinaryString(r.expectedValue),
		rueidis.BinaryString(r.value),
		expiryArgument(r.expiry, r.keepExpiry),
	}
	result, err := s.call(ctx, r.op, s.scripts.swap, []string{r.key}, args)
	if err != nil {
		return false, 0, err
	}
	applied, err := result.AsInt64()
	if err != nil {
		return false, 0, s.base.wrap(r.op, err, true, true)
	}
	if applied == 1 {
		s.stats.stored(len(r.value), 0)
	}
	return applied == 1, 0, nil
}

// drop removes a key when its version is still the expected one.
func (s *scriptCAS) drop(ctx context.Context, key string, expected int64) (bool, error) {
	result, err := s.call(ctx, iqkvs.OpCompareAndDelete, s.scripts.drop, s.keysFor(key),
		[]string{strconv.FormatInt(expected, 10)})
	if err != nil {
		return false, err
	}
	dropped, err := result.AsInt64()
	if err != nil {
		return false, s.base.wrap(iqkvs.OpCompareAndDelete, err, true, true)
	}
	return dropped == 1, nil
}

// call issues one program and recovers from a server that has forgotten it.
//
// The steady state is one round trip: the program is asked for by its hash, and
// the server has it because something ran it. A server that answers NOSCRIPT
// has had its cache flushed or has restarted, and the source goes with the same
// keys and arguments rather than being loaded separately, because SCRIPT LOAD
// would be a second round trip whose only purpose is to make the third one
// work.
//
// A function is asked for by name and has no such recovery: a library that is
// not there is a deployment step nobody performed, and reloading it here would
// be the provisioning the read-only diagnostics rule forbids. The error says so.
func (s *scriptCAS) call(
	ctx context.Context, op iqkvs.Operation, script luaScript, keys, args []string,
) (rueidis.RedisResult, error) {
	s.stats.trip()
	result := s.base.client.Do(ctx, s.build(script, keys, args))
	err := result.Error()
	if err == nil {
		return result, nil
	}
	if s.asFunction || !isNoScript(err) {
		return result, s.base.wrap(op, err, true, true)
	}
	s.stats.scriptReloads.Add(1)
	s.stats.trip()
	result = s.base.client.Do(ctx, s.buildSourceWith(script, keys, args))
	if err := result.Error(); err != nil {
		return result, s.base.wrap(op, err, true, true)
	}
	return result, nil
}

// build assembles one invocation.
//
// Every key goes through KEYS and every argument through ARGV, and the key
// count is the script's own rather than the call site's. Nothing here builds a
// command by joining strings: the builder writes each argument as its own
// protocol element, so a value that looks like a command is a value.
func (s *scriptCAS) build(script luaScript, keys, args []string) rueidis.Completed {
	count := script.keys
	if count == variableKeys {
		count = len(keys)
	}
	if s.asFunction {
		return s.base.client.B().Fcall().Function(script.name).
			Numkeys(int64(count)).Key(keys...).Arg(args...).Build()
	}
	return s.base.client.B().Evalsha().Sha1(script.sha).
		Numkeys(int64(count)).Key(keys...).Arg(args...).Build()
}

// buildSourceWith is the same invocation with the program's text instead of its
// hash, which is what a server that has forgotten it is sent.
func (s *scriptCAS) buildSourceWith(script luaScript, keys, args []string) rueidis.Completed {
	count := script.keys
	if count == variableKeys {
		count = len(keys)
	}
	return s.base.client.B().Eval().Script(script.source).
		Numkeys(int64(count)).Key(keys...).Arg(args...).Build()
}

// readWritten reads the reply the set and swap programs share.
//
// The shape is deliberately one shape: the first element says whether the write
// happened, the second is the version it is at, and the third is the value that
// was there when the caller asked for it. A program that answered differently
// per operation would be three reply formats to keep in step with three call
// sites.
func (s *scriptCAS) readWritten(op iqkvs.Operation, result rueidis.RedisResult) (casWritten, error) {
	items, err := result.ToArray()
	if err != nil {
		return casWritten{}, s.base.wrap(op, err, true, true)
	}
	if len(items) == 0 {
		return casWritten{}, driverutil.Wrap(op, driverName, errForeignFunctionReply,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
	}
	applied, err := items[0].ToString()
	if err != nil {
		return casWritten{}, s.base.wrap(op, err, true, true)
	}
	if applied != "1" {
		return casWritten{}, nil
	}
	written := casWritten{applied: true}
	if len(items) > 1 {
		version, err := items[1].ToString()
		if err != nil {
			return casWritten{}, s.base.wrap(op, err, true, true)
		}
		parsed, parseErr := strconv.ParseInt(version, 10, 64)
		if parseErr != nil {
			return casWritten{}, driverutil.Wrap(op, driverName, errForeignFunctionReply,
				driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
		}
		written.version = parsed
	}
	if len(items) > 2 {
		previous, err := items[2].ToString()
		if err != nil {
			return casWritten{}, s.base.wrap(op, err, true, true)
		}
		written.previous, written.hadPrevious = []byte(previous), true
	}
	return written, nil
}

// overheadFor is what one write costs beyond the caller's bytes.
//
// The envelope pays it in the value and the sidecar pays it in a second key,
// whose name and whose contents are both storage the caller did not ask for.
// Reporting both under one number is what lets B-RD-03 put the two strategies
// in one column.
func (s *scriptCAS) overheadFor(key string, version int64) int {
	switch s.rep {
	case repEnvelope:
		return len(envelopeTag) + len(envelopeSeparator) + len(strconv.FormatInt(version, 10))
	case repSidecar:
		return len(companionKey(key)) + len(strconv.FormatInt(version, 10))
	default:
		return 0
	}
}

// scriptArguments are the keys and the arguments one built command carried,
// kept beside it so that a batch the server has forgotten the program for can
// be sent again unchanged.
type scriptArguments struct {
	keys []string
	args []string
}

// isNoScript reports the server answering that it does not have the program.
//
// It is a text prefix because that is what the protocol carries: the reply is
// an error whose first word is the condition, and no client library turns it
// into a type. A prefix rather than a substring, so that a value quoted inside
// somebody else's error cannot be mistaken for one.
func isNoScript(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT")
}

// expiryArgument renders a write's expiry for a program.
//
// Zero clears whatever expiry the key had, which is what an ordinary write
// does; a negative number keeps it, which is KEEPTTL; and a positive number is
// the milliseconds to live. One argument rather than two, because two would
// have a combination that means nothing and a program that has to refuse it.
func expiryArgument(millis int64, keep bool) string {
	switch {
	case millis > 0:
		return strconv.FormatInt(millis, 10)
	case keep:
		return "-1"
	default:
		return "0"
	}
}

// boolArgument renders a flag for a program, which reads it as a character
// rather than parsing a word.
func boolArgument(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

// plainStore is the write path of a mode that keeps no version.
//
// It is the store's own methods rather than a program, and that is the point:
// when there is no version to maintain, a compare-and-swap mode changes nothing
// about what is stored or what is sent, so the only difference between the
// store from Open and this one is the swap itself. Any other difference would
// make the benchmark's unversioned rows a comparison between adapters.
func plainStore(ctx context.Context, s *Store, stats *casCounters, w casWrite) (casWritten, error) {
	o := iqkvs.WriteOptions{
		TTL:         time.Duration(w.expiry) * time.Millisecond,
		PreserveTTL: w.keepExpiry,
	}
	stats.trip()
	// The bytes are counted after the write rather than before it, so that a
	// conditional write that did not happen does not appear in the storage the
	// strategy asked for.
	written, err := plainWrite(ctx, s, w, o)
	if err == nil && written.applied {
		stats.stored(len(w.value), 0)
	}
	return written, err
}

// plainWrite is the store's own command for one write.
func plainWrite(ctx context.Context, s *Store, w casWrite, o iqkvs.WriteOptions) (casWritten, error) {
	switch {
	case w.cond == casAbsent:
		applied, err := s.Create(ctx, w.key, w.value, o)
		return casWritten{applied: applied}, err
	case w.cond == casPresent:
		applied, err := s.Replace(ctx, w.key, w.value, o)
		return casWritten{applied: applied}, err
	case w.wantPrevious:
		previous, had, err := s.Swap(ctx, w.key, w.value, o)
		return casWritten{applied: err == nil, previous: previous, hadPrevious: had}, err
	case w.expiry > 0:
		return casWritten{applied: true}, s.SetTTL(ctx, w.key, w.value, o.TTL)
	default:
		return casWritten{applied: true}, s.Set(ctx, w.key, w.value)
	}
}

// plainStoreMany is the batch write of a mode that keeps no version.
func plainStoreMany(ctx context.Context, s *Store, stats *casCounters, items []iqkvs.SetItem, atomic bool) error {
	stats.trip()
	for _, item := range items {
		stats.stored(len(item.Value), 0)
	}
	if atomic {
		return s.AtomicSetMany(ctx, items)
	}
	return s.SetMany(ctx, items)
}
