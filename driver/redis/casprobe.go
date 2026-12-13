package redis

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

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
	// casAnswerOutdated means the server has it from an earlier release of this
	// driver, whose programs do not do what this one's do.
	casAnswerOutdated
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
//
// A library from an earlier release is told from this one by the description its
// functions carry. Its functions have the same names and would answer, with the
// version rules this release replaced.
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
	listing, err := result.ToAny()
	if err != nil {
		return map[string]string{settingFunctionLibrary: "unknown"}, s.cfg.scrub(err)
	}
	if libraries, ok := listing.([]any); ok && len(libraries) == 0 {
		s.casProbe.setFunctionAnswer(casAnswerNo)
		return map[string]string{settingFunctionLibrary: "not loaded"}, nil
	}
	if !namesToken(listing, rediswire.FunctionLibraryRevision, 0) {
		s.casProbe.setFunctionAnswer(casAnswerOutdated)
		return map[string]string{settingFunctionLibrary: "outdated"}, nil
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
