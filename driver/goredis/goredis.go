package goredis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// driverName is what appears in errors, in descriptors and in the mapping
// document. It is the driver rather than the backend, because a second driver
// over the same backend ships beside this one and a caller reading an error
// needs to know which of them produced it.
const driverName = "goredis"

// The sizes this driver publishes as limits.
//
// They are the other Redis driver's numbers because they are the server's
// numbers. A client library cannot change what a bulk string may be.
const (
	// maxValueBytes is Redis's documented maximum bulk string, which is what a
	// value is. It is what the descriptor publishes until the probe reads the
	// server's own proto-max-bulk-len, and a store whose probe did not run
	// publishes it with the limits marked as unverified.
	maxValueBytes = 512 * 1024 * 1024
	// maxKeyBytes is the same protocol limit, cut down to what a key can
	// usefully be. A key of half a gigabyte is accepted by the server and
	// ruins it, and refusing one here costs a caller nothing they wanted.
	maxKeyBytes = 64 * 1024
)

// Store is a Redis-backed key-value store, reached through go-redis.
//
// It is the adapter between this repository's portable model and a server it
// does not own. Everything it claims about that server is either a property of
// the commands it sends or something the probe read at Open, and anything it
// could not read is published as unknown rather than assumed.
//
// It is the same store [github.com/iqhive/iqkvs/driver/redis] is, reached
// through the other client library: the same commands, the same envelope, the
// same key and expiry rules and the same descriptor fields, which the
// cross-driver tests in the development module hold the two to rather than
// leaving to prose.
type Store struct {
	// cfg is held behind a pointer rather than by value, and that is the whole
	// of what keeps this store's password out of a log.
	//
	// Package fmt walks a struct by reflection and will not call String,
	// GoString, Format or LogValue on anything it reached through an
	// unexported field, because such a value cannot be turned back into an
	// interface. So a store keeping its configuration by value prints every
	// character of it, credential included, the first time anybody writes %v
	// of the store, and no method on Config and no method on the password's
	// own type can prevent it. A pointer below the top level is printed as an
	// address, so there is nothing here to render.
	// [driverutil.KeepConfig] is where the rule is written down, and the
	// driver report printing check is what fails if this becomes a value again.
	cfg    *Config
	client redis.UniversalClient
	desc   iqkvs.Descriptor

	// own records whether Close must release the client. It follows from which
	// constructor ran rather than from an option, because the caller of New
	// still owns what they lent.
	own driverutil.Ownership

	// check is kept so that [Store.Reprobe] can issue the same diagnostics
	// Open did, under the same bound.
	check driverutil.OpenCheck

	// conns counts the connections this store's client holds, for a store that
	// built its own client. A store over a borrowed one leaves it nil, because
	// the caller dialled and this driver cannot see their seam.
	conns *connections

	// probe is what Open's probe found, for a caller that wants to know why a
	// capability is unknown.
	probe driverutil.ProbeReport

	// retries is what the client this store talks through was configured to do
	// about a failed command, which is section 6's no-hidden-retry rule seen
	// from the one side a driver can see it from. A store that built its own
	// client turned them off; a store over a borrowed one reports what the
	// caller chose, and reports that it could not tell where the client is a
	// shape whose setting this driver cannot read.
	retries retryPolicy

	closed atomic.Bool
	// closing serialises Close with itself, so that a second call neither
	// closes a borrowed client nor releases an owned one twice.
	closing sync.Mutex
}

// Descriptor returns the store's honest description of itself.
//
// It performs no input or output and returns the same value for the store's
// lifetime, including after Close: everything server-dependent in it was
// settled by the probe at Open, and nothing here reads the server again.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// String describes the store without the part of its configuration a log must
// not carry.
//
// It exists because of one path through package fmt. A verb that means nothing
// for a pointer is reported by printing the value the verb did not suit, and
// that report starts the walk again from the top, where a pointer is followed
// rather than shown as an address. So holding the configuration behind a
// pointer is not on its own enough: Store has to be able to answer for itself.
//
// It is the text rather than the whole of the answer. Package fmt asks a
// Stringer for %v, %s, %q, %x and %X and nothing else, so [Store.Format] is what
// carries this text to the verbs that took the path above.
//
// It reports the effective configuration and who owns the client, which is what
// somebody printing a store is looking for.
func (s *Store) String() string {
	return driverutil.RenderStore(driverName, s.cfg.String(), s.own)
}

// GoString renders the same text for %#v.
//
// The verb asks for Go source and there is no Go source for a live store, so
// what it prints is the description. It is kept beside [Store.Format] because a
// caller may hold this store behind a fmt.GoStringer and ask it directly, and
// because the two must not disagree about what a safe description is.
func (s *Store) GoString() string { return s.String() }

// LogValue renders the same text for log/slog.
//
// A handler is handed the store itself rather than a string, and the JSON
// handler marshals what it was handed rather than formatting it, so String
// alone leaves that handler walking the struct.
func (s *Store) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Format renders the same description under every verb a printer has.
//
// It is the method that decides this type. String answers five verbs and
// GoString one, and every verb outside those six took the path String describes
// and printed the configuration behind the pointer in full, the password with
// it. Package fmt consults a Formatter before either of the others and for
// every verb, so this is where the rule that a credential reaches no log is
// kept; [driverutil.FormatRedacted] says what each verb then prints.
func (s *Store) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, s.String())
}

// Client returns the go-redis client this store issues its commands through.
//
// It is the escape hatch section 6 requires and the driver report item 14 asks the
// documentation to state, and it is how a caller reaches what this driver
// deliberately does not wrap: scripting, streams, sorted sets and every other
// Redis data type. What comes back is the client itself, so a caller who closes
// it has closed this store's connection too.
//
// It returns a different type from the other Redis driver's hatch, necessarily:
// the hatch exists to hand back the native client, and the native client is the
// thing the two drivers do not share. That makes it the one part of the surface
// no cross-driver check reaches, which the mapping document says in as many
// words rather than leaving a reader to notice.
func (s *Store) Client() redis.UniversalClient { return s.client }

// Unwrap returns the same client, under the name the design uses for a
// driver's escape hatch.
//
// It is not the error chain's Unwrap and not the wrapper stack's: a store is
// neither an error nor a wrapper. The two spellings exist because callers reach
// for both, and a check that wants to find the hatch asserts
// [driverutil.EscapeHatch] rather than looking for either name.
func (s *Store) Unwrap() redis.UniversalClient { return s.client }

// NativeClient returns the client with its type erased, so that a check can
// find the escape hatch by asserting an interface.
func (s *Store) NativeClient() any { return s.client }

// OpenConnections returns how many connections this store's client holds.
//
// It is counted at the seam this driver owns, which is the dial function it
// gave the client library, and it is what section 10 asks a remote driver to
// report and no Store surface can. A store built over a client the caller lent
// returns minus one, because the caller dialled and their pool is theirs.
func (s *Store) OpenConnections() int {
	if s.conns == nil {
		return -1
	}
	return s.conns.count()
}

// ProbeReport returns what the probe at Open found and what it could not.
//
// A caller reading a descriptor field as unknown looks here to learn whether
// the command was refused, failed or never ran, which is the difference between
// a locked-down deployment and a broken one.
func (s *Store) ProbeReport() driverutil.ProbeReport { return s.probe }

// RetryPolicy reports what the client this store talks through does about a
// command that failed.
//
// It is exported because section 6's rule is about the whole path a command
// takes and a caller can only see half of it. This driver retries nothing; what
// the client library does is the other half, and over a borrowed client it is
// the caller's own decision, which they are entitled to read back rather than
// remember.
func (s *Store) RetryPolicy() RetryPolicy { return s.retries.public() }

// Close releases the store.
//
// It is idempotent and safe to call concurrently, it closes only a client this
// store built, and a client lent to [New] is still usable afterwards. Every
// operation after it returns [iqkvs.ErrClosed].
func (s *Store) Close() error {
	s.closing.Lock()
	defer s.closing.Unlock()
	if s.closed.Swap(true) {
		return nil
	}
	// the instrumentation attachment's fourth lifecycle event. See driver/redis's for why it arrived
	// two phases after the other three.
	if s.cfg.Logger != nil {
		s.cfg.Logger.Info("closed a redis store over go-redis",
			"driver", driverName,
			"addresses", len(s.cfg.Addrs),
			"cluster", s.cfg.Cluster,
			"client", s.own.String())
	}

	// The client's Close blocks until its pending calls finish, so the flag is
	// set first: an operation that arrives while this is running is refused
	// rather than issued into a client that is going away.
	return s.own.Release(func() error {
		err := s.cfg.scrub(s.client.Close())
		if s.conns != nil {
			// The client library's Close returns the pooled connections and
			// closes them, and it can return while a connection is still open
			// with a background loop parked on it. A store whose Close has
			// returned has released its resources, so whatever is left goes
			// here.
			s.conns.closeRemaining()
		}
		return err
	})
}

// Ping verifies that the server responds and re-issues the probe's
// diagnostics.
//
// It never changes the descriptor. Section 4 makes a descriptor constant for
// the store's lifetime, so what a re-probe learns reaches the caller through
// [Store.Reprobe] rather than by mutating what other goroutines are reading.
func (s *Store) Ping(ctx context.Context) error {
	if s.closed.Load() {
		return driverutil.Closed(iqkvs.OpPing, driverName)
	}
	if err := s.ping(ctx); err != nil {
		return s.wrap(ctx, iqkvs.OpPing, err, false, true)
	}
	return nil
}

// Reprobe issues the section 4 diagnostics again and reports what answered.
//
// It is how an operator finds out that the server's configuration has changed
// under a running store. The descriptor does not change, because a caller
// reading one must be able to rely on it for the store's lifetime; what changed
// is in the report.
func (s *Store) Reprobe(ctx context.Context) driverutil.ProbeReport {
	if s.closed.Load() {
		return driverutil.ProbeReport{}
	}
	return s.check.Reprobe(ctx, s.desc)
}

// ping issues the liveness command, without the closed check, so that Open can
// use it before there is a store to close.
func (s *Store) ping(ctx context.Context) error {
	// The scrub is here rather than at the caller because this error does not
	// pass through wrap: the health check wraps it, and a connection that
	// authenticates lazily can answer the first command with the handshake's
	// own failure, which is the one that quotes the password back.
	return s.cfg.scrub(s.client.Ping(ctx).Err())
}

// guard refuses an operation on a closed store, and one whose context is
// already done.
//
// The order is deliberate and is the driver report item 2's last clause: a call whose
// context was cancelled before it started must send nothing, and the only way
// to be sure of that is to look at the context before building the command
// rather than to let the client library notice while writing it.
func (s *Store) guard(ctx context.Context, op iqkvs.Operation) error {
	if s.closed.Load() {
		return driverutil.Closed(op, driverName)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
	}
	return nil
}

// wrap turns a client library error into the portable one, classifying it.
//
// isWrite and sent are what decide whether a failure is ambiguous: a write that
// was put on the wire and then lost its connection may have been applied, and
// nothing in this repository retries such an operation on the caller's behalf.
//
// A server that does not have a command this driver issues is the one case
// where the kind is decided here rather than by the classifier. It is a server
// older than the version window the package documentation states, and it is an
// operation this backend cannot perform rather than a failure of the store, so
// a caller can tell it from an outage by the sentinel and still reach the
// server's own error with errors.As.
//
// The context is a parameter because of a shape this client library has and the
// other does not. go-redis applies the caller's deadline as a deadline on the
// socket, so a call whose context expired comes back as an input or output
// timeout rather than as the context's own error, and errors.Is against
// context.DeadlineExceeded is what a caller writes. The context is therefore
// consulted first: a call whose context is done reports the context's error
// with the library's beside it, so both the idiomatic check and the server's
// own text reach the caller.
func (s *Store) wrap(ctx context.Context, op iqkvs.Operation, err error, isWrite, sent bool) error {
	if err == nil {
		return nil
	}
	if cause := expired(ctx); cause != nil && !errors.Is(err, cause) && !errors.As(err, new(redis.Error)) {
		// A reply the server sent is excluded, and the exclusion is the whole
		// care in this branch. A server that refused a write and a context that
		// expired a moment later are two facts, and only the first says what
		// happened to the write; naming the context as the cause of a refusal
		// the server made would turn a decision into an ambiguity.
		//
		// The classification is still the one the failure earns, because
		// whether a write took effect is decided by what happened on the wire
		// rather than by which error names the reason.
		return driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: %w", cause, s.cfg.scrub(err)), classify(err, isWrite, sent))
	}
	class := classify(err, isWrite, sent)
	absent := commandAbsent(err)
	// Both judgements are made on the error the client library returned,
	// because both read its type and its text, and the scrub happens between
	// them and the wrapping so that the sentinel added below survives it: an
	// error whose text carried a credential is replaced rather than wrapped, so
	// anything added to the chain afterwards is still in the chain.
	err = s.cfg.scrub(err)
	if absent {
		class = driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever}
		err = fmt.Errorf("%w: goredis: this server does not have a command this driver issues, so it is older than the window the package documentation states: %w",
			iqkvs.ErrUnsupported, err)
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// expired is the caller's own reason for a call that ended, which is not always
// what ctx.Err() says at the moment this runs.
//
// go-redis sets the socket deadline from the context's, so the two fire at the
// same instant and the netpoller can win the race: the read returns an input or
// output timeout while the context's own timer goroutine has not run yet and
// ctx.Err() is still nil. The call then reports the socket's error, and
// errors.Is against context.DeadlineExceeded — which is what a caller writes —
// is false for a call that ended on exactly that deadline.
//
// A deadline that has passed is a deadline that has passed, whoever noticed
// first, so this reads the deadline rather than waiting to be told about it.
// The test that found this had been passing for two phases and failed on a busy
// afternoon, which is how a race of this shape always presents itself.
func expired(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// validateKey applies the published key limits before anything is sent.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	return driverutil.ValidateKey(op, driverName, key, s.desc.Limits, s.cfg.AllowEmptyKey)
}

// validateValue applies the published value limit before anything is sent.
func (s *Store) validateValue(op iqkvs.Operation, value []byte) error {
	return driverutil.ValidateValue(op, driverName, value, s.desc.Limits)
}

// validateWrite applies the published limits to a key and a value before
// anything is sent.
//
// Before, not after. A driver that learnt an oversized value from the server's
// reply has spent a round trip to discover something it already knew, and has
// put the whole value on the wire to do it.
func (s *Store) validateWrite(op iqkvs.Operation, key string, value []byte) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	return s.validateValue(op, value)
}

// Ensure the store satisfies the interfaces it claims, at compile time rather
// than at the first call. The list is also the shortest statement of what this
// driver implements: an interface that is absent from it is one a caller's type
// assertion fails, which is the explicit-capability rule and is why an unimplemented operation
// is not a method that always returns an error.
//
// It is the same list the other Redis driver's store satisfies, and a
// cross-driver test holds the two to that rather than leaving it to whoever
// edits one of them.
var (
	_ iqkvs.ManagedStore      = (*Store)(nil)
	_ iqkvs.AppendReader      = (*Store)(nil)
	_ iqkvs.TTLWriter         = (*Store)(nil)
	_ iqkvs.Toucher           = (*Store)(nil)
	_ iqkvs.Persister         = (*Store)(nil)
	_ iqkvs.GetToucher        = (*Store)(nil)
	_ iqkvs.ExpirationReader  = (*Store)(nil)
	_ iqkvs.ConditionalWriter = (*Store)(nil)
	_ iqkvs.Exister           = (*Store)(nil)
	_ iqkvs.Counter           = (*Store)(nil)
	_ iqkvs.Swapper           = (*Store)(nil)
	_ iqkvs.BatchReader       = (*Store)(nil)
	_ iqkvs.BatchWriter       = (*Store)(nil)
	_ iqkvs.AtomicBatcher     = (*Store)(nil)
	_ iqkvs.Scanner           = (*Store)(nil)
	_ iqkvs.Sizer             = (*Store)(nil)
	_ iqkvs.PrefixDeleter     = (*Store)(nil)
	_ iqkvs.Pinger            = (*Store)(nil)
	_ iqkvs.Inspector         = (*Store)(nil)
	_ driverutil.EscapeHatch  = (*Store)(nil)
)
