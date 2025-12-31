package goredis

import (
	"github.com/redis/go-redis/v9"
)

// Retrying is a position this driver takes rather than a behaviour it inherits,
// and this file is where the position is written down.
//
// Section 6 forbids adapter-level retry beyond what the native client
// unavoidably does. The reason is not tidiness: a retried write is an ambiguous
// write the caller was never told about. A SET that reached the server and lost
// its connection before the reply may have been applied; sending it again
// either does nothing or overwrites a value somebody else wrote in between, and
// the caller sees one success and cannot tell which happened. The portable model
// says so in a field, Classification.Ambiguous, and a retry underneath the
// adapter makes that field describe something that has already happened twice.
//
// go-redis retries by default: Options.MaxRetries is three unless it is set, and
// the library resends a command after a connection failure, a pool timeout or a
// read timeout. That is the one place where this client library's default and
// the design disagree, and the disagreement is resolved here rather than
// left to whoever writes a Config.
//
// The resolution has two halves, because there are two constructors.
//
// [Open] builds the client, so it sets MaxRetries to the value that turns
// retries off, and nothing in this driver offers a way to turn them back on.
// A caller who wants retries has a supported way to have them: build the client
// themselves and use [New], where the policy is theirs, is visible in their own
// code, and is reported in the descriptor rather than hidden in this one.
//
// [New] borrows the client, so it changes nothing about it. Rewriting a
// caller's option would be this driver reaching into an object it does not own,
// and refusing the client for its retry setting would be refusing the client
// New exists to accept. What it does instead is read the setting and publish
// it: the descriptor carries a note, the store answers [Store.RetryPolicy], and
// a caller who asked for linearizable reads gets Undeclared consistency over a
// borrowed client anyway, for this reason among others.
//
// One more of this library's defaults is settled in the same place and for the
// same reason. go-redis ignores the deadline on the caller's context unless
// Options.ContextTimeoutEnabled is set: without it, a call whose context expires
// in a millisecond still waits the client's own read timeout, which is several
// seconds by default. The portable contract makes the caller's context the
// bound on an operation, so [Open] sets the option, and a borrowed client that
// does not have it is reported rather than corrected.

// RetryPolicy is what the client a store talks through does about a command
// that failed, and whether it honours the deadline on the caller's context.
//
// The second is here rather than in a type of its own because it is the same
// kind of fact: a decision the client library made that the portable contract
// has an opinion about, which [Open] settles and a borrowed client brings with
// it.
type RetryPolicy struct {
	// Retries reports whether the client resends a failed command.
	Retries bool
	// Attempts is how many further attempts the client makes after the first.
	// It is meaningful only when Retries is set.
	Attempts int
	// HonoursContext reports whether a deadline on the caller's context bounds
	// the wait for a reply.
	//
	// go-redis ignores it unless Options.ContextTimeoutEnabled is set: without
	// that, a call whose context expires in a millisecond still waits the
	// client's own read timeout, which defaults to several seconds. The
	// portable contract makes the caller's context the bound on an operation,
	// so [Open] sets it; a borrowed client that does not have it reports false
	// here and carries a note in the descriptor.
	HonoursContext bool
	// Known reports whether this driver could read the settings at all. A
	// client shape whose options this driver cannot reach leaves it false, and
	// a caller must then read the other fields as "not known" rather than as
	// "no".
	Known bool
}

// noRetries is the value of go-redis's own setting that turns retrying off.
//
// It is minus one rather than zero, which is the library's own convention and
// the sort of detail that is wrong in half the code that sets it: zero leaves
// the library's default of three in place, so a driver that wrote zero meaning
// "none" would be retrying every failed write three times while its
// documentation said it retried nothing.
const noRetries = -1

// retryPolicy is the internal form, kept on the store.
type retryPolicy struct {
	attempts       int
	honoursContext bool
	known          bool
}

// public renders the policy for a caller.
func (p retryPolicy) public() RetryPolicy {
	return RetryPolicy{
		Retries:        p.known && p.attempts > 0,
		Attempts:       max(p.attempts, 0),
		HonoursContext: p.known && p.honoursContext,
		Known:          p.known,
	}
}

// note is what the descriptor says about the policy, or the empty string when
// there is nothing a caller needs to know.
//
// A store that turned retries off says nothing: it is the behaviour the
// design requires and a note for every store that behaves correctly is
// a note nobody reads. The two cases that do produce one are a borrowed client
// that retries and a borrowed client whose setting could not be read.
func (p retryPolicy) notes() []string {
	if !p.known {
		return []string{"The client was lent to this store and its retry policy could not be read, because the client is a shape whose options this driver cannot reach. A client that resends a failed command turns a write that may have been applied into a write reported as applied once, so a caller who needs that not to happen builds the client with retries off."}
	}
	var out []string
	if p.attempts > 0 {
		out = append(out, "The client was lent to this store with retries on, so the client resends a command that failed on its connection. A write that reached the server and lost its reply may therefore be applied twice, and this store reports the second attempt's outcome as though it were the only one. Section 6 asks an adapter not to do this; a client built by Open has retries off, and this one was not built by Open.")
	}
	if !p.honoursContext {
		out = append(out, "The client was lent to this store without ContextTimeoutEnabled, so a deadline on the caller's context does not bound the wait for a reply: a call whose context expires in a millisecond still waits the client's own read timeout. The portable contract makes the caller's context the bound on an operation, and a client built by Open sets that option; this one was not built by Open.")
	}
	return out
}

// retryPolicyOf reads what a client was configured to do about a failed
// command.
//
// It is a type switch rather than a method on the interface because go-redis
// publishes the options on the concrete clients and not on UniversalClient. The
// two shapes this driver builds are covered, the third the library has is a
// ring of independent servers, which this driver never builds and which a
// caller may still lend; that one leaves the answer unknown, and unknown is
// published as unknown rather than guessed at the library's default, because
// the default is what a caller most often means to have changed.
func retryPolicyOf(client redis.UniversalClient) retryPolicy {
	switch c := client.(type) {
	case *redis.Client:
		o := c.Options()
		return retryPolicy{attempts: o.MaxRetries, honoursContext: o.ContextTimeoutEnabled, known: true}
	case *redis.ClusterClient:
		o := c.Options()
		return retryPolicy{attempts: o.MaxRetries, honoursContext: o.ContextTimeoutEnabled, known: true}
	default:
		return retryPolicy{}
	}
}
