package redis

import (
	"context"
	"fmt"
	"strconv"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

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
	errFunctionLibraryOutdated = fmt.Errorf(
		"%w: redis: the function mode needs this release's library, and the one loaded on this server is from an earlier release; an operator replaces it with FUNCTION LOAD REPLACE from redis.FunctionLibrary, which stores that have not been upgraded can go on calling",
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
		case casAnswerUnknown, casAnswerOutdated:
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
		case casAnswerOutdated:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, errFunctionLibraryOutdated,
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
