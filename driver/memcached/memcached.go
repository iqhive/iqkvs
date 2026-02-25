package memcached

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// driverName is what appears in errors, in descriptors and in the mapping
// document.
//
// It is the driver rather than the protocol. All four variants are this driver,
// they share a mapping document and a module, and a caller reading an error
// wants to know which driver produced it; which protocol it was speaking is in
// the descriptor's implementation string and in [Store.Protocol].
const driverName = "memcached"

// Store is a memcached-backed key-value store.
//
// It is an interface rather than a struct, and that is the shape of decision
// point criterion 35 rather than a preference. The four protocols do not afford the
// same operations: only the meta protocol can ask whether a key exists without
// fetching it or read a remaining expiry, and only two of the four have both
// halves of a compare-and-swap. the explicit-capability rule says an operation a store cannot
// perform is a method it does not have rather than a method that returns an
// error, so the concrete type behind this interface differs with
// [Config.Protocol] and a caller asks with a type assertion:
//
//	if e, ok := store.(iqkvs.Exister); ok { ... }
//
// or through [iqkvs.FeaturesOf], which is the composable way to ask. What every
// variant has is here.
type Store interface {
	iqkvs.ManagedStore
	iqkvs.AppendReader
	iqkvs.ImmutableReader
	iqkvs.StringWriter
	iqkvs.TTLWriter
	iqkvs.Toucher
	iqkvs.Persister
	iqkvs.GetToucher
	iqkvs.ExpirationReader
	iqkvs.ConditionalWriter
	iqkvs.Counter
	iqkvs.BatchReader
	iqkvs.BatchWriter
	iqkvs.Sizer
	iqkvs.Pinger
	iqkvs.Inspector
	driverutil.EscapeHatch

	// Protocol reports which of the four wire implementations this store uses.
	Protocol() Protocol

	// Client returns the native client this store issues its commands through,
	// which is the escape hatch section 6 requires.
	//
	// Its type is the protocol's: the adapter's is the maintained client's,
	// and the three written here return this package's own. That is why the
	// declared type is any and why [AdapterClient] exists for the one a caller
	// is likely to want back.
	Client() any

	// Unwrap returns the same client, under the second name the design
	// uses for a driver's escape hatch. It is not the error chain's Unwrap and
	// not the wrapper stack's: a store is neither an error nor a wrapper.
	Unwrap() any

	// ProbeReport says what the probe at Open learnt and what it could not,
	// which is how an operator finds out why a capability is unknown.
	ProbeReport() driverutil.ProbeReport

	// Reprobe issues the section 4 diagnostics again and reports what
	// answered, without changing the descriptor.
	Reprobe(ctx context.Context) driverutil.ProbeReport

	// FlushAll empties every server this store is connected to.
	//
	// It is the only thing here that removes a key nobody named, it is refused
	// unless [Config.AllowFlush] permits it, and it is spelled with the name of
	// the command it issues rather than as a portable Clear, because this
	// store's scope is a server it shares with every other program using it.
	FlushAll(ctx context.Context) error

	// OpenConnections reports how many connections this store holds, counted
	// where this driver dials.
	//
	// A store over a borrowed client counts only what this driver opened for
	// itself, which is the connection its diagnostics go over: the client's own
	// pool was dialled by the caller and is theirs to count.
	OpenConnections() int

	// OperationDials reports how many connections this store has opened for
	// the operations its callers issue, counted since it was opened.
	//
	// It differs from [Store.OpenConnections] in two ways, and both are what a
	// caller measuring a pool needs. It is a total rather than a level, so a
	// store that closed a connection and opened another holds as many as it did
	// and has dialled one more, which is how a pool narrower than the callers
	// sharing it becomes visible at all: such a pool closes a connection
	// whenever one caller finishes while the free list is full and opens one
	// whenever the next finds it empty, and its level never moves. And it
	// leaves out the connection a protocol that cannot read a remaining expiry
	// keeps for its diagnostics, which is opened once and which no operation of
	// a caller's goes over, so the figure is about the pool the work crosses.
	//
	// A store over a borrowed client answers minus one, for the reason
	// [Store.OpenConnections] gives: that pool is the caller's and a number
	// invented here would be a number about nothing.
	OperationDials() int
}

// store is what every variant is made of.
//
// The three exported shapes are this with nothing added, this with the
// compare-and-swap pair, and that with the two reads only the meta protocol
// can perform. Everything portable lives here and is written once: validation,
// expiry conversion, counter arithmetic, batching and the descriptor.
type store struct {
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
	cfg     *Config
	tr      transport
	encoder driverutil.KeyEncoder
	desc    iqkvs.Descriptor

	// help issues the commands the chosen protocol cannot express. For the two
	// text protocols it is the transport itself; for the binary client and the
	// adapter it is a small classic client this store owns.
	help helper
	// ownsHelper says whether Close must release the helper, which it must not
	// when the helper and the transport are the same object.
	ownsHelper bool

	// own records whether Close must release the client. It follows from which
	// constructor ran rather than from an option, because the caller of New
	// still owns what they lent.
	own driverutil.Ownership

	// check is kept so that Reprobe can issue the same diagnostics Open did,
	// under the same bound.
	check driverutil.OpenCheck
	// probe is what Open's probe found, for a caller that wants to know why a
	// capability is unknown.
	probe driverutil.ProbeReport

	// native is what the escape hatch returns.
	native any

	// instance ties a version token to the store that minted it, which
	// memcached's per-server, restart-resetting identifiers make necessary
	// rather than tidy. [newInstance] says why.
	instance [8]byte

	// metaSupport is what the probe learnt about the server's meta commands.
	//
	// It is one atomic word rather than a pair of booleans, and the reason is
	// that [Store.Reprobe] issues the same diagnostics from whatever goroutine
	// the caller is on and may be called from several at once. Two callers
	// re-probing a store at the same moment wrote the two booleans
	// concurrently, which is a data race whose consequence is that nobody can
	// say what the field holds afterwards.
	//
	// Three states rather than two, because a probe that did not run has not
	// said the server lacks the commands: [metaUnasked] is the absence of an
	// answer, which is what stops a store that never probed from refusing to
	// open.
	metaSupport atomic.Int32

	// clock is the time this driver reads when it converts an expiry past the
	// thirty-day boundary into an absolute one. It is nil outside tests, where
	// a test sets it to reach a boundary that is otherwise a month away.
	clock func() time.Time

	closed atomic.Bool
	// closing serialises Close with itself, so that a second call neither
	// closes a borrowed client nor releases an owned one twice.
	closing sync.Mutex
}

// What the probe learnt about the server's meta commands.
const (
	// metaUnasked is no answer, which is a probe that did not run or was
	// refused rather than a server that said no.
	metaUnasked int32 = iota
	// metaPresent is a server that answered the meta get.
	metaPresent
	// metaAbsent is a server that answered that it has no such command.
	metaAbsent
)

// versionedStore is a store whose protocol has both halves of a
// compare-and-swap.
//
// Both halves, because the portable interface is one interface: a protocol that
// can condition a write on a token and cannot condition a delete on one would
// satisfy half of it, and half of it is not something a caller can use.
type versionedStore struct{ *store }

// metaStore is a store on the meta protocol, which is the only one that can
// read a remaining expiry and ask about a key without fetching it.
type metaStore struct{ versionedStore }

// Descriptor returns the store's honest description of itself.
//
// It performs no input or output and returns the same value for the store's
// lifetime, including after Close: everything server-dependent in it was
// settled by the probe at Open, and nothing here reads a server again.
func (s *store) Descriptor() iqkvs.Descriptor { return s.desc }

// String describes the store without the part of its configuration a log must
// not carry.
//
// It exists because of one path through package fmt. A verb that means nothing
// for a pointer is reported by printing the value the verb did not suit, and
// that report starts the walk again from the top, where a pointer is followed
// rather than shown as an address. So holding the configuration behind a
// pointer is not on its own enough: store has to be able to answer for itself.
//
// It is the text rather than the whole of the answer. Package fmt asks a
// Stringer for %v, %s, %q, %x and %X and nothing else, so [store.Format] is what
// carries this text to the verbs that took the path above.
//
// It reports the effective configuration and who owns the client, which is what
// somebody printing a store is looking for.
func (s *store) String() string {
	return driverutil.RenderStore(driverName, s.cfg.String(), s.own)
}

// GoString renders the same text for %#v.
//
// The verb asks for Go source and there is no Go source for a live store, so
// what it prints is the description. It is kept beside [store.Format] because a
// caller may hold this store behind a fmt.GoStringer and ask it directly, and
// because the two must not disagree about what a safe description is.
func (s *store) GoString() string { return s.String() }

// LogValue renders the same text for log/slog.
//
// A handler is handed the store itself rather than a string, and the JSON
// handler marshals what it was handed rather than formatting it, so String
// alone leaves that handler walking the struct.
func (s *store) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Format renders the same description under every verb a printer has.
//
// What it is not is what keeps a credential out of a log for this type. The
// comment that said so was wrong in both halves and is worth replacing rather
// than deleting, because the mechanism it got wrong is real elsewhere. A verb
// outside the six String and GoString answer is reported by printing the
// operand, and that report restarts the walk from the top, so the first pointer
// it meets is followed rather than shown as an address. In the sibling etcd
// driver that first pointer is the configuration, and removing the method there
// really does print the password. Here it is not: [Open] returns a metaStore or
// a versionedStore, each of which holds this type behind a pointer of its own,
// so the report is spent on that pointer and the configuration below it is
// printed as an address.
//
// That depth is the whole of the argument, and the sentence that used to follow
// it was false. A store of this driver can be carrying a credential: it keeps a
// [*Config], a Config carries [driverutil.TLS]'s ClientKeyPEM, and this
// driver's own driver report subject names that key as one of its two secrets and
// drives a store holding one through every verb. What [Config.Validate] refuses
// is a user and a password, which is a different thing and says nothing about
// key material. [Config.Format] is the method that stands where this one was
// said to, because a Config is a value with exported fields and a caller may
// print one.
//
// What this method does buy is still worth having, and it is two things. The
// verbs outside those six otherwise print this store's insides rather than its
// description: the whole descriptor with its notes, the transport, the pool and
// the addresses of what they hold. And it keeps the rule from resting on the
// depth above, which an ordinary change could remove by flattening the shape
// Open returns, with nothing in that change to say it was about a credential.
// Package fmt consults a Formatter before either of the other two and for every
// verb, so one method answers all of them; [driverutil.FormatRedacted] says
// what each then prints, and TestEveryVerbRendersTheDescription fails if this
// method is removed.
func (s *store) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, s.String())
}

// Protocol reports which of the four wire implementations this store uses.
func (s *store) Protocol() Protocol { return s.tr.protocol() }

// Client returns the native client this store issues its commands through.
func (s *store) Client() any { return s.native }

// Unwrap returns the same client, under the design's second name for the
// escape hatch.
func (s *store) Unwrap() any { return s.native }

// NativeClient returns the client with its type erased, so that a check can
// find the escape hatch by asserting an interface.
func (s *store) NativeClient() any { return s.native }

// ProbeReport returns what the probe at Open found and what it could not.
func (s *store) ProbeReport() driverutil.ProbeReport { return s.probe }

// Reprobe issues the section 4 diagnostics again and reports what answered.
//
// It never changes the descriptor. Section 4 makes a descriptor constant for
// the store's lifetime, so what a re-probe learns reaches the caller through
// the report rather than by mutating what other goroutines are reading.
func (s *store) Reprobe(ctx context.Context) driverutil.ProbeReport {
	if s.closed.Load() {
		return driverutil.ProbeReport{}
	}
	return s.check.Reprobe(ctx, s.desc)
}

// OpenConnections reports how many connections this store holds, counted where
// this driver dials rather than guessed from a pool size.
//
// A borrowed client contributes nothing, because the caller dialled it and this
// driver cannot see their seam; what is counted then is the connection this
// driver opened beside it.
func (s *store) OpenConnections() int {
	n := s.tr.openConnections()
	if s.ownsHelper {
		if h, ok := s.help.(interface{ openConnections() int }); ok {
			if m := h.openConnections(); m >= 0 {
				if n < 0 {
					return m
				}
				return n + m
			}
		}
	}
	return n
}

// OperationDials reports how many connections this store has opened for the
// operations its callers issue.
//
// It is the transport's own count and not the helper's. The helper is a
// connection the diagnostics of a protocol that cannot read a remaining expiry
// go over, opened when the store was, and counting it here would put a fixed
// connection nobody's operation uses into a figure about the pool that carries
// the work.
func (s *store) OperationDials() int { return s.tr.operationDials() }

// Close releases the store.
//
// It is idempotent and safe to call concurrently, it closes only what this
// store built, and a client lent to [New] is still usable afterwards. Every
// operation after it returns [iqkvs.ErrClosed].
//
// The helper is closed whatever the ownership says, because this store dialled
// it: a caller who lent a client did not lend the connection this driver opened
// to ask the server about itself.
func (s *store) Close() error {
	s.closing.Lock()
	defer s.closing.Unlock()
	if s.closed.Swap(true) {
		return nil
	}

	// the instrumentation attachment's fourth lifecycle event. See driver/redis's for why it arrived
	// two phases after the other three.
	if s.cfg.Logger != nil {
		s.cfg.Logger.Info("closed a memcached store",
			"driver", driverName,
			"protocol", string(s.tr.protocol()),
			"servers", len(s.cfg.Addrs),
			"client", s.own.String())
	}

	var err error
	if s.ownsHelper && s.help != nil {
		err = s.help.close()
	}
	if releaseErr := s.own.Release(s.tr.close); releaseErr != nil && err == nil {
		err = releaseErr
	}
	return err
}

// Ping verifies that every server answers.
func (s *store) Ping(ctx context.Context) error {
	if err := s.guard(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	return s.wrap(iqkvs.OpPing, s.tr.ping(ctx), false)
}

// FlushAll empties every server this store is connected to.
func (s *store) FlushAll(ctx context.Context) error {
	if err := s.guard(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	if !s.cfg.AllowFlush {
		return driverutil.InvalidConfig(driverName, "AllowFlush",
			"does not permit FlushAll, which empties every server this store is connected to, including the keys of every other program sharing them")
	}
	return s.wrap(iqkvs.OpClear, s.tr.flushAll(ctx), true)
}

// guard refuses an operation on a closed store, and one whose context is
// already done.
//
// The order is deliberate and is the driver report item 2's last clause: a call whose
// context was cancelled before it started must send nothing, and the only way
// to be sure of that is to look at the context before building the command
// rather than to let a client library notice while writing it. It is also the
// whole of what the adapter can do about a context, because the maintained
// client's methods take none.
func (s *store) guard(ctx context.Context, op iqkvs.Operation) error {
	if s.closed.Load() {
		return driverutil.Closed(op, driverName)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
	}
	return nil
}

// statsHelper is whatever can issue the section 4 diagnostics for this store.
//
// The transport where the protocol can, and the helper where it cannot, which
// at the moment is the adapter alone: the maintained client exposes no way to
// send a stats command.
func (s *store) readStats(ctx context.Context, arg string) ([]serverStats, error) {
	if s.tr.features().stats {
		return s.tr.stats(ctx, arg)
	}
	if s.help == nil {
		return nil, errUnsupportedByProtocol(s.tr.protocol(), "issue a stats command")
	}
	return s.help.stats(ctx, arg)
}

// remaining reads an item's remaining expiry, through the transport where the
// protocol can and through the helper where it cannot.
func (s *store) remaining(ctx context.Context, key string) (time.Duration, bool, uint64, bool, error) {
	if s.tr.features().remaining {
		return s.tr.remaining(ctx, key)
	}
	if s.help == nil {
		return 0, false, 0, false, errUnsupportedByProtocol(s.tr.protocol(), "read an item's remaining expiry")
	}
	return s.help.remaining(ctx, key)
}

// Ensure each shape satisfies the interfaces it claims, at compile time rather
// than at the first call. The three lists are also the shortest statement of
// what the four variants differ by: an interface absent from a shape is one a
// caller's type assertion fails on, which is the explicit-capability rule and is why an
// unimplemented operation is not a method that always returns an error.
var (
	_ Store                   = (*store)(nil)
	_ Store                   = (*versionedStore)(nil)
	_ Store                   = (*metaStore)(nil)
	_ iqkvs.VersionedReader   = (*versionedStore)(nil)
	_ iqkvs.NumericVersion    = (*versionedStore)(nil)
	_ iqkvs.CompareAndSwapper = (*versionedStore)(nil)
	_ iqkvs.VersionedReader   = (*metaStore)(nil)
	_ iqkvs.CompareAndSwapper = (*metaStore)(nil)
	_ iqkvs.Exister           = (*metaStore)(nil)
	_ iqkvs.ExpirationReader  = (*store)(nil)
)
