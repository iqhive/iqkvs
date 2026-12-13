package failover

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// DefaultRecoveryInterval is how long the secondary is used before the primary
// is pinged again.
const DefaultRecoveryInterval = 10 * time.Second

// Dropped is every capability this wrapper refuses whatever the two stores
// declare, because none of them survives a switch with its meaning intact.
//
// It is exported so that a caller can see the answer without running the code,
// and so that the reason can be read beside it in the package documentation
// rather than inferred from a descriptor.
const Dropped = iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev |
	iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapConditional |
	iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes | iqkvs.CapPrefixLen |
	iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapTxn | iqkvs.CapImage | iqkvs.CapSnapshot

// Clock supplies the time this wrapper measures recovery on.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
}

// Options configure the wrapper.
type Options struct {
	// RecoveryInterval is how long the secondary is used before the primary is
	// pinged again. Zero means [DefaultRecoveryInterval].
	RecoveryInterval time.Duration

	// Clock supplies the time. Nil means the wall clock.
	Clock Clock
}

// Option configures the wrapper.
type Option func(*Options)

// WithRecoveryInterval sets how long the secondary is used before the primary
// is pinged again.
func WithRecoveryInterval(d time.Duration) Option {
	return func(o *Options) { o.RecoveryInterval = d }
}

// WithClock supplies the time recovery is measured on.
func WithClock(c Clock) Option { return func(o *Options) { o.Clock = c } }

// Store sends calls to a second store when the first stops answering.
type Store struct {
	primary   iqkvs.Store
	secondary iqkvs.Store
	desc      iqkvs.Descriptor
	opts      Options
	clock     Clock

	// mu guards which store is current and when the primary is next probed. It
	// is on the store's own struct because there is no package-level mutable
	// state anywhere in this library.
	mu       sync.Mutex
	onBackup bool
	probeAt  time.Time

	// closed is set by Close and read by every call the pair offers, because
	// Close leaves both stores open and neither would say that the pair is
	// closed. A call the pair refuses because it lacks the capability, Scan,
	// Keys and NewIterator over stores that cannot enumerate included, says
	// unsupported whether or not the pair is closed.
	closed atomic.Bool

	primaryPinger iqkvs.Pinger

	primaryFeatures   iqkvs.FeatureSet
	secondaryFeatures iqkvs.FeatureSet
	features          iqkvs.FeatureSet
}

// Wrap returns a store that uses secondary while primary is not answering.
func Wrap(primary, secondary iqkvs.Store, opts ...Option) *Store {
	switch {
	case primary == nil:
		panic("iqkvs/failover: Wrap requires a primary store")
	case secondary == nil:
		panic("iqkvs/failover: Wrap requires a secondary store")
	case primary == secondary:
		panic("iqkvs/failover: the primary and the secondary are the same store, " +
			"which is a failover that cannot fail over")
	}

	var o Options
	for _, fn := range opts {
		fn(&o)
	}
	if o.RecoveryInterval <= 0 {
		o.RecoveryInterval = DefaultRecoveryInterval
	}

	s := &Store{primary: primary, secondary: secondary, opts: o, clock: o.Clock}
	if s.clock == nil {
		s.clock = wallClock{}
	}

	s.primaryFeatures = iqkvs.FeaturesOf(primary)
	s.secondaryFeatures = iqkvs.FeaturesOf(secondary)
	s.primaryPinger, _ = s.primaryFeatures.Pinger()

	// The floor is what is true of both stores, and it is not the answer. What
	// weakens a failover is the caller being moved between the two without
	// being told, which is true even where the two are identical.
	floor := iqkvs.IntersectDescriptors(iqkvs.Inspect(primary), iqkvs.Inspect(secondary))
	s.desc = iqkvs.ApplyRebuild(floor, iqkvs.Rebuild{
		Wrapper: "failover",
		Drop:    Dropped,
		Mutate: func(d *iqkvs.Descriptor) {
			// Capped, and never raised: a pair that promises nothing about
			// consistency still promises nothing through a failover. Raising
			// unknown to eventual was once written here, and the rebuild
			// refuses a wrapper that adds a promise, so Wrap panicked over any
			// two stores that publish no descriptor.
			if d.Consistency > iqkvs.Eventual {
				d.Consistency = iqkvs.Eventual
			}
			// Not because either store evicts, but because a switch takes data
			// out of the caller's view with nothing having evicted it, which is
			// the only sense in which a caller can act on this field.
			d.Retention = iqkvs.MayEvict
			// No enumeration through the pair can be resumed, whatever the
			// two stores can do. A cursor belongs to the store that produced
			// it, and the pair produces none: no portable call hands one out,
			// so a cursor a caller holds came from elsewhere, at best from one
			// of the two stores directly, and the pair cannot tell which. The
			// current store can change at any call, between the two halves of
			// an interrupted enumeration as well, and the other store would
			// refuse the token or read it as a position in its own keys.
			// [Store.Scan], [Store.Keys] and [Store.NewIterator] refuse every
			// cursor accordingly.
			d.Scan.Resumable = false
			d.Notes = append(d.Notes, s.notes()...)
		},
	})
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).
		Within(s.primaryFeatures, 0).Within(s.secondaryFeatures, 0)
	return s
}

// wallClock is the clock a caller who supplies none gets.
type wallClock struct{}

// Now returns the wall-clock time.
func (wallClock) Now() time.Time { return time.Now() }

// notes are what the descriptor carries about the switch.
func (s *Store) notes() []string {
	return []string{
		"calls go to one of two stores and nothing is written to both, so a value written before a " +
			"switch-over is not in the store that answers after it",
		"a write whose failure is ambiguous is returned rather than reissued against the other store, " +
			"because a write that may have been applied and is then reissued has been applied twice",
		"the primary is pinged every " + s.opts.RecoveryInterval.String() +
			" while the secondary is in use, on the next call rather than on a timer",
	}
}

// Descriptor describes the pair.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns the primary, which is what a caller means by the store
// underneath: it is the one this wrapper returns to whenever it can.
func (s *Store) Unwrap() iqkvs.Store { return s.primary }

// Stores returns the primary and the secondary.
func (s *Store) Stores() (primary, secondary iqkvs.Store) { return s.primary, s.secondary }

// OnSecondary reports whether calls are currently going to the secondary.
//
// It is for a metric and for a test. A caller who branches on it is racing with
// every other caller of the same store.
func (s *Store) OnSecondary() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.onBackup
}

// Close closes the pair and neither store.
//
// Both were opened by the caller, who is the one that knows when they are
// finished with, and they may be in use elsewhere.
func (s *Store) Close() error {
	s.closed.Store(true)
	return nil
}

// refuseClosed refuses a call made after Close, or returns nil. A nil context
// is reported ahead of it, which is the order the memory engines report the two
// in.
func (s *Store) refuseClosed(ctx context.Context, op iqkvs.Operation) error {
	switch {
	case !s.closed.Load():
		return nil
	case ctx == nil:
		return s.nilContext(op)
	default:
		return s.closedErr(op)
	}
}

// current returns the store to try first and the one to try after it.
//
// It is also where recovery happens: while the secondary is in use, the first
// call after the interval pings the primary and switches back if it answers.
// The ping is on this caller's path, which is the price of a wrapper that
// starts no goroutine, and it is one ping per interval rather than one per
// call.
//
// A call made with a nil context, or with one that had already ended, does not
// ping; see [Store.probeDue].
func (s *Store) current(ctx context.Context) (first, second iqkvs.Store) {
	if s.probeDue(ctx) {
		if s.primaryAnswers(ctx) {
			s.recovered()
			return s.primary, s.secondary
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.onBackup {
		return s.secondary, s.primary
	}
	return s.primary, s.secondary
}

// probeDue reports whether this call should ping the primary, and claims the
// probe so that a hundred concurrent callers send one ping rather than a
// hundred.
//
// A call made with a nil context, or with one that had already ended, does not
// claim it, and leaves the ping to the next call. The ping would carry that
// context. A primary that checks it, as the kvtest fake and the memory engines
// at their default do, would fail the ping for the caller's reason, and such a
// call used to spend the ping so: the primary, healed or not, waited another
// interval to be asked again. A primary that does not check a cancelled
// context, as a memory engine built with CheckContext off does not, answered a
// ping whose context had ended, and the pair went back to it on that call; it
// now goes back on the next call with a live context. Such an engine still
// refuses a nil context, because the check the memory engines share refuses
// one before it reads CheckContext, so a call with a nil context spent the ping
// there as well. The context is asked only once a ping is due, so a pair on its
// primary asks it nothing. A context that ends while the ping is made is not
// treated so: the ping has been spent, and the next call waits for the next
// interval, as it does after any failed ping, so that callers whose deadlines
// end before a primary that is down answers do not each ping it in turn.
func (s *Store) probeDue(ctx context.Context) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()
	if !s.onBackup || now.Before(s.probeAt) {
		return false
	}
	if ctx == nil || ctx.Err() != nil {
		return false
	}
	s.probeAt = now.Add(s.opts.RecoveryInterval)
	return true
}

// primaryAnswers asks the primary whether it is back.
//
// A ping where the primary has one, because that is the cheapest question and
// the one section 25 names. Where it has none, the answer is no: the next
// call is not sent to the primary speculatively, because a speculative call is
// a write as often as a read and this wrapper does not send a write to a store
// it believes is down.
func (s *Store) primaryAnswers(ctx context.Context) bool {
	if s.primaryPinger == nil {
		return false
	}
	return s.primaryPinger.Ping(ctx) == nil
}

// recovered puts the primary back in front.
func (s *Store) recovered() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onBackup = false
}

// switched records that a store stopped answering, and returns whether the
// other one is worth trying.
func (s *Store) switched(failed iqkvs.Store) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if failed == s.primary {
		if !s.onBackup {
			s.onBackup = true
			s.probeAt = s.clock.Now().Add(s.opts.RecoveryInterval)
		}
		return true
	}
	// The secondary is what failed. There is nowhere further to go: the primary
	// is where this wrapper was already trying to get back to, and the call
	// that reached the secondary at all had just failed against it.
	return false
}

// read runs a call against the store that is current, and against the other if
// the first one stops answering.
func (s *Store) read(ctx context.Context, op iqkvs.Operation, call func(iqkvs.Store) error) error {
	if err := s.refuseClosed(ctx, op); err != nil {
		return err
	}
	first, second := s.current(ctx)

	err := call(first)
	if err == nil || !s.unwell(ctx, err) {
		return err
	}
	if !s.switched(first) {
		return err
	}
	next := call(second)
	if next == nil || !s.unwell(ctx, next) {
		return next
	}
	return s.bothFailed(op, err, next)
}

// write runs a call against the store that is current, and against the other
// only where the error model permits.
//
// The rule is the error and retry model's, seen from a different destination: a write that may
// have been applied is not reissued anywhere, because a write applied to the
// primary and then applied again to the secondary has been applied twice in the
// only sense a caller cares about. The store still switches over, because an
// ambiguous failure is still evidence that the backend is unwell.
func (s *Store) write(ctx context.Context, op iqkvs.Operation, call func(iqkvs.Store) error) error {
	if err := s.refuseClosed(ctx, op); err != nil {
		return err
	}
	first, second := s.current(ctx)

	err := call(first)
	if err == nil || !s.unwell(ctx, err) {
		return err
	}
	switchable := s.switched(first)
	if iqkvs.IsAmbiguous(err) || !switchable {
		return err
	}
	next := call(second)
	if next == nil || !s.unwell(ctx, next) {
		return next
	}
	return s.bothFailed(op, err, next)
}

// unwell reports whether a failure says the store rather than the request is
// the problem.
//
// A call whose own context ended does not, whatever it returned: a caller who
// cancels, or who set a deadline the backend was never going to meet, has said
// something about their program rather than about the store. Nor does a call
// made with a nil context, which is the caller's mistake whatever the store
// asked answered; asking a nil context whether it had ended panicked. Nor does
// an error the caller's own View function returned.
func (s *Store) unwell(ctx context.Context, err error) bool {
	return ctx != nil && ctx.Err() == nil && !errkind.Callers(err) && errkind.Backend(errkind.Of(err))
}

// bothFailed is what a caller gets when neither store answered.
//
// Both failures are kept rather than one, because which of them a reader needs
// is not knowable from here, and they are joined rather than reformatted so
// that each driver's own redaction survives: a message rebuilt from two error
// strings is a message nobody redacted.
//
// An ambiguous failure of the second store goes first, so that the error is
// not read as one that may be retried; see [errkind.Join].
func (s *Store) bothFailed(op iqkvs.Operation, primary, secondary error) error {
	return errkind.Join(
		fmt.Errorf("iqkvs/failover: %s failed against both stores: %w", op, primary),
		secondary,
	)
}

// closedErr reports a call the pair answers itself after Close.
func (s *Store) closedErr(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindClosed,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrClosed,
	}
}

// nilContext reports a call the pair answers itself that was made with a nil
// context, which is invalid whatever it asks.
func (s *Store) nilContext(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrInvalidArgument,
	}
}

// unsupported reports an operation this pair does not offer.
func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindUnsupported,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrUnsupported,
	}
}
