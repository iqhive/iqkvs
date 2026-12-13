package redis

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// driverName is what appears in errors, in descriptors and in the mapping
// document. It is the driver rather than the backend, because a second driver
// over the same backend ships beside this one and a caller reading an error
// needs to know which of them produced it.
const driverName = "redis"

// The sizes this driver publishes as limits.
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

// Store is a Redis-backed key-value store.
//
// It is the adapter between this repository's portable model and a server it
// does not own. Everything it claims about that server is either a property of
// the commands it sends or something the probe read at Open, and anything it
// could not read is published as unknown rather than assumed.
type Store struct {
	// cfg is held behind a pointer rather than by value, and that is the whole
	// of what keeps this store's credentials out of a log.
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
	client rueidis.Client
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

	// database is the logical database the client is on. For a store over a
	// borrowed client it is zero until [NewWatching] has asked the server,
	// because nothing else here needs it.
	database int

	// probe is what Open's probe found, for a caller that wants to know why a
	// capability is unknown.
	probe driverutil.ProbeReport

	// notify is what the probe learnt about keyspace notifications, which
	// decides whether a watching store can be built at all. It is written by
	// every probe, including the ones [Store.Reprobe] issues on a live store,
	// which is why the answers in it are atomic rather than plain fields.
	notify notifyReadiness

	// casProbe is what the probe learnt for the compare-and-swap strategy the
	// configuration selected, which is nothing at all for a store that selected
	// none. It is read by the constructor that builds the strategy and written
	// by every probe, including the ones [Store.Reprobe] issues on a live store,
	// which is why the answers in it are atomic rather than plain fields.
	casProbe casReadiness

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

// Client returns the rueidis client this store issues its commands through.
//
// It is the escape hatch section 6 requires, and it is how a caller reaches
// what this driver deliberately does not wrap: scripting, streams, sorted sets
// and every other Redis data type. What comes back is the client itself, so a
// caller who closes it has closed this store's connection too.
func (s *Store) Client() rueidis.Client { return s.client }

// Unwrap returns the same client, under the name the design uses for a
// driver's escape hatch.
//
// It is not the error chain's Unwrap and not the wrapper stack's: a store is
// neither an error nor a wrapper. The two spellings exist because callers reach
// for both, and a check that wants to find the hatch asserts
// [driverutil.EscapeHatch] rather than looking for either name.
func (s *Store) Unwrap() rueidis.Client { return s.client }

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
	// the instrumentation attachment says a driver accepts a logger for open, health check, probe
	// outcome and close, and for a long time the first three arrived as the
	// attributes of one line at open while the fourth arrived nowhere. This is
	// the fourth. driver/file is the shape it follows, being the only store in
	// the tree that had one.
	if s.cfg.Logger != nil {
		s.cfg.Logger.Info("closed a redis store",
			"driver", driverName,
			"addresses", len(s.cfg.Addrs),
			"cluster", s.cfg.Cluster,
			"client", s.own.String())
	}

	// The client's Close blocks until its pending calls finish, so the flag is
	// set first: an operation that arrives while this is running is refused
	// rather than issued into a client that is going away.
	return s.own.Release(func() error {
		s.client.Close()
		if s.conns != nil {
			// The client library's Close waits for the calls in flight and
			// then releases what it holds, and it can return while a
			// connection is still open with its background loops parked on it.
			// A store whose Close has returned has released its resources, so
			// whatever is left goes here.
			s.conns.closeRemaining()
		}
		return nil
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
		return s.wrap(iqkvs.OpPing, err, false, true)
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
	return s.cfg.scrub(s.client.Do(ctx, s.client.B().Ping().Build()).Error())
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
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite, sent bool) error {
	if err == nil {
		return nil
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
		err = fmt.Errorf("%w: redis: this server does not have a command this driver issues, so it is older than the window the package documentation states: %w",
			iqkvs.ErrUnsupported, err)
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// validateKey applies the published key limits before anything is sent.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	return driverutil.ValidateKey(op, driverName, key, s.desc.Limits, s.cfg.AllowEmptyKey)
}

// validateValue applies the published value limit before anything is sent.
func (s *Store) validateValue(op iqkvs.Operation, value []byte) error {
	return driverutil.ValidateValue(op, driverName, value, s.desc.Limits)
}

// Ensure the store satisfies the interfaces it claims, at compile time rather
// than at the first call. The list is also the shortest statement of what this
// driver implements: an interface that is absent from it is one a caller's type
// assertion fails, which is the explicit-capability rule and is why an unimplemented operation
// is not a method that always returns an error.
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
