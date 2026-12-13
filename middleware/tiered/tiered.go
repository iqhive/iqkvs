package tiered

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/singleflight"
)

// Dropped is every capability this wrapper refuses whatever its two tiers
// declare.
//
// Counting and sizing go because a key present in both tiers is one key and a
// sum counts it twice, which is the argument the namespace wrapper already
// makes about a prefix over a shared backend; an image goes because an image of
// a cache in front of a store is an image of neither.
const Dropped = iqkvs.CapLen | iqkvs.CapExactLen |
	iqkvs.CapBytes | iqkvs.CapExactBytes | iqkvs.CapPrefixLen |
	iqkvs.CapSnapshot | iqkvs.CapImage

// DefaultFillTimeout bounds a read of L2 made on behalf of a caller whose own
// context may end first, and under [WithWriteBack] the removal from L1 of a
// write a flush dropped.
const DefaultFillTimeout = 5 * time.Second

// DefaultWriteBackLimit is how many writes may be recorded under write-back
// before one of them pays for flushing all of them, and how many waiting writes
// one key may keep.
const DefaultWriteBackLimit = 1024

// WritePolicy says where a write goes.
type WritePolicy uint8

// The write policies.
const (
	// WriteThrough writes to L2 and to L1, and returns once L2 has the write.
	// It is the zero value because it is the one whose acknowledgement means
	// what a caller will read it as.
	WriteThrough WritePolicy = iota
	// WriteAround writes to L2 alone and removes the key from L1, so that the
	// next read is answered by L2 and fills L1 from what L2 holds then, where a
	// read fills L1 at all; the package documentation says when one does. It
	// is what a write-heavy workload wants, because writing through a cache
	// that nobody reads is work spent on a key nobody asked for.
	WriteAround
	// WriteBack writes to L1 alone and flushes to L2 later. It is an
	// experiment and is not reachable through [WithWritePolicy]; see
	// [WithWriteBack] for what it costs.
	WriteBack
)

// String names the policy for a descriptor or a log line.
func (p WritePolicy) String() string {
	switch p {
	case WriteAround:
		return "write-around"
	case WriteBack:
		return "write-back"
	default:
		return "write-through"
	}
}

// Options configure the tier.
type Options struct {
	// Write says where a write goes. The zero value is [WriteThrough].
	Write WritePolicy

	// L1TTL bounds how long a value may stay in L1 whatever L2 says. Zero
	// leaves it unbounded, which is only safe where something else
	// invalidates.
	L1TTL time.Duration

	// FillTimeout bounds a read of L2 made on behalf of a caller, and under
	// [WriteBack] the removal from L1 of a write a flush dropped. Zero means
	// [DefaultFillTimeout].
	FillTimeout time.Duration

	// WriteBackLimit is how many writes may be recorded under [WriteBack]
	// before one of them flushes all of them, and how many waiting writes one
	// key may keep, and never fewer than two; see [WithWriteBack]. Zero means
	// [DefaultWriteBackLimit].
	WriteBackLimit int

	// Invalidation is a feed of events whose keys are removed from L1 as they
	// arrive. Nil means none.
	Invalidation Feed

	// Clock supplies the time a waiting write's expiry is measured on under
	// [WriteBack]. Nil means the wall clock; see [WithClock].
	Clock Clock

	// watchL2 records that the feed is to be built from L2's own watch. It is
	// unexported because it is not a setting: it is which of two ways
	// [WithWatchInvalidation] and [WithInvalidationFeed] were called, and a
	// caller who set both fields of an Options literal would be saying
	// something this wrapper has no answer for.
	watchL2 bool
}

// Clock supplies the time this wrapper measures a waiting write's expiry on.
//
// It is here so that a test can drive an expiry without sleeping through it,
// and so that a program whose L1 runs on a clock of its own can hand the tier
// the same one. L1 and L2 enforce their own expiries on their own clocks,
// which are not this one; the package documentation says what happens where
// they differ.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
}

// wallClock is the clock a caller who supplies none gets.
type wallClock struct{}

// Now returns the wall-clock time.
func (wallClock) Now() time.Time { return time.Now() }

// Feed is a source of invalidation events.
//
// It is the seam every push-based invalidation mechanism arrives through: an
// L2 watch is one, and a backend that pushes its own invalidations, such as
// Redis client tracking, is another. The wrapper does not care which, because
// what it does with an event is the same either way.
type Feed func(ctx context.Context) iter.Seq2[iqkvs.Event, error]

// Option configures the tier.
type Option func(*Options)

// WithWritePolicy sets where a write goes.
//
// It accepts [WriteThrough] and [WriteAround]. [WriteBack] is reached through
// [WithWriteBack] and not here, because a policy that may lose an acknowledged
// write is not one to select by changing a constant.
func WithWritePolicy(p WritePolicy) Option {
	if p == WriteBack {
		panic("iqkvs/tiered: write-back is reached through WithWriteBack, " +
			"which says in its own name what it costs")
	}
	return func(o *Options) { o.Write = p }
}

// WithWriteBack writes to L1 alone and flushes to L2 later.
//
// It is an experiment with known defects, and it is not for production: the
// package documentation lists them under "Write-back has known defects".
//
// It is an experiment and it is off by default, and this is what that means
// rather than a word in a document: until something flushes it, an
// acknowledged write has reached L1 and this process and not L2, so the store
// may genuinely lose a write it told a caller it had taken. The descriptor
// says so — [iqkvs.Descriptor.Retention] and [iqkvs.Descriptor.Durability]
// become the weaker of the two tiers', and durability is no better than
// [iqkvs.ProcessLocal], because a delete waiting for the flush is recorded
// nowhere but in this process — so a caller who asked through [iqkvs.Require]
// for retention or durability that the tier cannot keep is refused rather
// than surprised. With [WithInvalidationFeed] or [WithWatchInvalidation] as
// well, retention is [iqkvs.MayEvict] whatever the tiers promise: the feed
// removes values that are waiting for the flush from L1, and a read of such a
// value before the flush takes it to be gone and forgets it, so the flush
// leaves it out.
//
// A value written under this policy is held in L1 under its own expiry and not
// under [WithL1TTL]'s bound, because a waiting value L1 no longer has is taken
// to be gone by the next read before the flush, so a bound shorter than the
// caller's expiry would discard an acknowledged write. It stays there on those
// terms after the flush; the bound applies to what a read fills from L2.
//
// A write that names an expiry is also given a deadline on the tier's clock
// ([WithClock]) when it is acknowledged. L1 serves the write while it has it.
// A read that finds L1 without the write while it is waiting, or while the
// flush in progress is writing it, with its deadline passed or no further
// ahead than the expiry resolution L1 publishes, answers absent and leaves a
// delete of the key waiting in its place, which the next flush makes on L2,
// unless the flush in progress had taken the write and drops it, as below,
// which takes the delete away with it. The flush gives L2 what is left of the
// expiry when it reaches the write, or a delete when nothing is left, and L2
// counts what it was given from when it arrives. The package documentation
// says what that leaves a read, and what happens where the tiers' clocks
// differ from the tier's.
//
// Nothing here runs on a timer. Pending writes reach L2 when limit writes have
// been recorded since a flush last took what was waiting, a key that flush
// failed to write counted once, when [Store.Flush] is called, before an
// enumeration, a DeletePrefix or an operation on a key's expiry, and at
// [Store.Close]; [Store.Clear] discards them instead. A limit of zero means
// [DefaultWriteBackLimit]. The limit also bounds how many waiting writes one
// key keeps, and never to fewer than two, as below.
//
// A write that L2's descriptor says L2 refuses is refused before it is
// acknowledged: a Set, SetTTL or Delete, or an item of SetMany or DeleteMany,
// whose key is beyond the limit L2 publishes or empty where L2 offers no empty
// key ([iqkvs.CapEmptyKey]), and a Set, SetTTL or item of SetMany whose value
// is beyond the limit L2 publishes, whose expiry is longer than the longest L2
// publishes ([iqkvs.TTLDescriptor.Max]), or which names an expiry where L2
// takes none. An expiry where L2 takes none is refused first, as unsupported,
// which is how write-through refuses that one; then a key, a value and an
// expiry beyond what L2 publishes, in that order, as invalid, never to be
// retried and naming L2's driver. A waiting write L2 refuses at a flush as
// invalid, unsupported, internal or full, with a retry class of never and not
// ambiguous, is dropped by that flush, which takes that classification, L2's
// driver's, as given: it is no longer waiting, the flush reports it as a write
// that did not take effect, naming its operation and not its key, and it writes
// to L2 in its place the newest of the waiting writes of the key that this one
// replaced, and that one replaced in turn, that L2 takes, dropping and
// reporting each L2 refuses for good as well; where L2 fails to take one of
// them for now, none is dropped, and all wait for the next flush, behind any
// write of the key recorded meanwhile, a newer write or a read's delete for the
// refused write's expiry, that is still waiting when that flush ends. The
// dropped write is taken out of L1 unless a newer write of the key is waiting,
// so that the key reads as L2 has it. Any other failure leaves it waiting: a
// refusal classified with any retry class but never, or as ambiguous, which a
// driver gives a refusal that clears, waits until L2 takes it, and so does one
// classified unknown whatever its retry class, so a write L2 refuses every time
// in such a way fails every later flush. An operation other than Flush that
// flushes before it asks L2, and whose flush did nothing worse than drop
// writes, does not run, and says that it may be retried at once; Flush, whose
// flush did nothing worse and whose removals from L1 succeed, pushes L2's
// buffers and returns the reports behind L2's failure to push them, if it
// fails, and where a removal from L1 fails it returns that failure without
// pushing them. The package documentation says what a write keeps of the ones
// it replaced, what a write of a key that keeps as many as it may does first,
// what is lost where a key is given more writes than it keeps while flushes
// fail to write it, what happens where L1 fails to take a dropped write out,
// what a driver that classifies as never to be retried a refusal that clears
// costs, and which L2 in this repository refuses a write every time in a way
// that leaves it waiting.
//
// The write that brings the pending writes to the limit flushes them before it
// returns. If that flush fails, because L2 failed to take a write or refused
// one for good, L1 failed to take a dropped write out, or the caller's context
// ended while the flush waited for another caller's, the write has taken
// effect all the same. It has been written to L1 and recorded as waiting, and
// from then on it fares as any waiting write does: L2 has it already, or a
// flush is writing it there, or it waits for a later flush, which writes it
// there if L2 accepts it and drops it if L2 refuses it for good, as above; a
// later write of the key replaces it; and a read that finds it gone from L1
// forgets it, unless its expiry has passed, as above. Where later writes of
// the key replaced it while it waited and its flush dropped every one of them,
// the flush wrote the newest of the older writes L2 took in their place, this
// one unless a read's delete for an expiry waited between them, or dropped
// this one as well where L2 refused it for good, when its error says so, as
// below; and where more writes of the key than it keeps were made while
// flushes failed to write it, this one may have been let go, as the package
// documentation says. So its error
// says it may have taken effect ([iqkvs.IsAmbiguous]), with the kind of the
// flush's first failure, or a conflict where the flush failed in no way but
// dropping other writes. The exception is a write its own flush dropped
// because L2 refused it for good: that did not take effect, and its error
// says so, with the drop's report first.
func WithWriteBack(limit int) Option {
	return func(o *Options) {
		o.Write = WriteBack
		o.WriteBackLimit = limit
	}
}

// WithClock supplies the time a waiting write's expiry is measured on under
// [WithWriteBack]. Without it the tier uses the wall clock.
//
// A write-back write that names an expiry is given a deadline on this clock
// when it is acknowledged, before it is written to L1, and L1 is given the
// write's whole expiry, which it measures on its own clock. The deadline is
// what the tier consults and L1's expiry is what L1 enforces, so the two agree
// where L1's clock advances as this one does, whatever the offset between
// their readings. The package documentation's section on write-back says what
// the deadline decides and what a difference between this clock and either
// tier's does.
func WithClock(c Clock) Option {
	return func(o *Options) { o.Clock = c }
}

// WithL1TTL bounds how long a value may stay in L1 whatever L2 says.
//
// It is the invalidation mechanism that needs nothing from the backend and
// costs nothing to run: a bounded L1 entry is wrong for at most that long. A
// tier with no other mechanism and no bound here is one whose staleness has no
// bound either. Under [WithWriteBack] a value written through this store is
// not a bounded entry; see there.
func WithL1TTL(d time.Duration) Option {
	return func(o *Options) { o.L1TTL = d }
}

// WithFillTimeout bounds a read of L2 made on behalf of a caller, and under
// [WithWriteBack] the removal from L1 of a write a flush dropped, which is
// made under the caller's values but not its cancellation or deadline.
func WithFillTimeout(d time.Duration) Option {
	return func(o *Options) { o.FillTimeout = d }
}

// WithInvalidationFeed removes a key from L1 as each event naming it arrives.
//
// This is the seam a backend's own invalidation arrives through, such as Redis
// client tracking, which no wrapper can speak on a driver's behalf.
//
// An event that cannot name the keys that changed, a reset, a lag or a
// required resync, and a failure of the feed, empty L1. A feed that ends, with
// a failure or without one, is called again after a pause that grows to a few
// seconds while the feed delivers nothing, until [Store.Close], and L1 is
// emptied before each call. A change made after that and before the new
// subscription has taken hold is reported to nobody. Over an L1 that
// cannot be emptied, which is one whose feature set offers no
// [iqkvs.Clearer], they leave every entry in place, stale for as long as L1
// keeps it, and the descriptor's notes say so. The same holds for
// [WithWatchInvalidation].
//
// Under [WithWriteBack] it may discard a value that is waiting for the flush,
// and the descriptor's retention is [iqkvs.MayEvict]; see there.
func WithInvalidationFeed(f Feed) Option {
	return func(o *Options) { o.Invalidation = f }
}

// WithWatchInvalidation removes a key from L1 as L2 reports it changed.
//
// It requires L2 to be an [iqkvs.Watcher] and starts one goroutine, which
// [Store.Close] stops and waits for. It is exact in what it names and it is not
// synchronous: the window between L2's write and the event arriving is
// staleness, which is why this wrapper never claims better than
// [iqkvs.Eventual] whatever mechanism is in use.
//
// Under [WithWriteBack] it may discard a value that is waiting for the flush,
// as [WithInvalidationFeed] may, and the descriptor's retention is
// [iqkvs.MayEvict]. A key written again after a flush, before L2's event for
// that flush has arrived, is one such value: the event removes it from L1.
// What a reset leaves in an L1 that cannot be emptied is as
// [WithInvalidationFeed] says.
func WithWatchInvalidation() Option {
	return func(o *Options) {
		o.Invalidation = nil
		o.watchL2 = true
	}
}

// fill is what one read of L2 produced, shared among everybody who asked at
// once.
type fill struct {
	value []byte
	found bool
	// seen is the count of the key's stripe that the read which began the
	// fill took before it asked L1. A caller that took a higher count began
	// after a change to the key that the fill's read of L2 may predate; see
	// [Store.fillFromL2].
	seen uint64
}

// Store puts a cache in front of a store.
type Store struct {
	l1   iqkvs.Store
	l2   iqkvs.Store
	own  driverutil.Ownership
	opts Options

	desc     iqkvs.Descriptor
	features iqkvs.FeatureSet
	l1f      iqkvs.FeatureSet
	l2f      iqkvs.FeatureSet

	// fills shares one L2 read among every caller that missed on the same key
	// at the same time. It is a correctness requirement rather than an
	// optimisation: N concurrent misses that become N L2 reads are N chances
	// to fill L1 from N different moments, and the last of them to land wins.
	fills singleflight.Group[fill]
	// base is the context a fill runs under, which is this store's rather than
	// any one caller's, because a caller who goes away must not cancel a fill
	// that other callers are waiting on.
	base   context.Context //nolint:containedctx // deliberate: a shared fill cannot run under one caller's context
	cancel context.CancelFunc

	// keys is the lock each key's L1 entry is changed under; see keylock.go.
	keys *keyLocks

	// clock is what a waiting write's deadline is measured on: Options.Clock,
	// or the wall clock.
	clock Clock
	// l1Resolution is the expiry resolution L1 publishes, which is how early
	// by the tier's clock L1 may expire a value whose clock lags real time by
	// up to its resolution, as a coarse clock does; see [Store.readWaiting].
	l1Resolution time.Duration
	// l2Limits, l2TTLMax, l2EmptyKey and l2Driver are L2's published limits,
	// the longest expiry it publishes that it takes, whether it offers an
	// empty key, and its name, which a write-back write is held to before it
	// is acknowledged; see [Store.refuseWhatL2CannotHold].
	l2Limits   iqkvs.Limits
	l2TTLMax   time.Duration
	l2EmptyKey bool
	l2Driver   string
	// l1Driver is L1's name, which a failure of L1's that carries no
	// classification is reported under; see [Store.classified].
	l1Driver string

	mu      sync.Mutex
	closed  bool
	pending map[string]pendingWrite
	// counted is what the limit is measured against: each write recorded
	// since a flush last took what was waiting, and each key a flush put back
	// because L2 failed to take it, once. Counting every write, and not only
	// the keys waiting, has a key written many times between flushes flush
	// before it keeps more writes than the limit ([pendingWrite.replaced]);
	// counting a key put back once, and not every write it keeps, keeps a key
	// L2 goes on failing to take from making every later write flush.
	counted int
	// keep is how many waiting writes one key keeps: the limit, and never
	// fewer than two.
	keep int
	// seq is the number the last write recorded as waiting was given.
	seq uint64
	// inflight is what the flush in progress took from pending and has not
	// finished writing to L2, or what a Clear in progress took while L2 is
	// being cleared. Until then, a read must still find those writes waiting:
	// L2 does not have them, or still has what they replaced.
	inflight map[string]pendingWrite
	// unserving is each key whose write a flush dropped and whose removal
	// from L1 failed, which the next flush makes again; see
	// [Store.unserveHeld].
	unserving map[string]struct{}
	// dropping is the number of each write a flush has dropped, from the
	// drop until the removal from L1 that follows it has held the write's
	// key's lock, so that a read that found the write waiting before the drop
	// and decides after it that the write has expired does not record a
	// delete for it; see [Store.written] and [Store.expirePending].
	dropping map[uint64]struct{}
	// flushing is held by the one flush that may write to L2 at a time, from
	// taking the pending writes to the last of them reaching L2, and by Clear
	// from taking them to L2 being cleared. It is a channel with room for one
	// rather than a mutex, so that a caller's context can end the wait for it
	// (lockFlush). It is taken before mu, and a goroutine that holds it takes
	// no key's lock.
	flushing chan struct{}
	// watching counts the invalidation goroutine, so that Close waits for it
	// rather than leaving it to be collected.
	watching sync.WaitGroup
	// recording is nil outside this package's tests. A test sets it before
	// using the store, to hold a write-back write where it begins to record
	// itself as waiting: after its L1 write, and under the key's lock unless
	// the lock has been let go too early. No hook on either tier can hold a
	// write there, because nothing between the two is a call to a tier.
	recording func()

	closeOnce  sync.Once
	closeErr   error
	closedFlag atomic.Bool

	gets, hits, misses atomic.Uint64
	l1Hits, l2Reads    atomic.Uint64
	sets, deletes      atomic.Uint64
	batches, batchKeys atomic.Uint64
	invalidations      atomic.Uint64
}

// pendingWrite is one write, and under [WriteBack] one the tier is holding.
//
// hasTTL is apart from ttl because a write that named an expiry of zero is
// invalid and a write that named none is not, and a wrapper that inferred one
// from the other would turn the first into the second.
type pendingWrite struct {
	value   []byte
	ttl     time.Duration
	hasTTL  bool
	deleted bool
	// deadline is when a write-back write with an expiry stops being there,
	// on the tier's clock, taken when the write is acknowledged. It is zero
	// for a write with no expiry and under every other policy.
	deadline time.Time
	// seq tells one write-back write from another of the same key: it is
	// given when the write is recorded as waiting, and is zero otherwise.
	seq uint64
	// replaced is the write-back write of the same key that this one
	// replaced while both waited, which keeps the one it replaced in turn,
	// and so back to the first write of the key that L2 has not had, so that
	// a flush that drops this one because L2 refused it for good writes the
	// newest of them that L2 takes in its place ([Store.flushKey]). A chain
	// holds at most Store.keep writes: where a write would make it longer,
	// its oldest is let go and the one before it is marked shed.
	//
	// A chain a flush has taken is walked without mu, so it is never changed
	// while it is in inflight: a chain rebuilt there, or merged, is built
	// again from copies ([pendingWrite.over], [chained]). A chain in pending
	// is walked by nobody, and recordPending shortens one in place, under mu,
	// so that a key at its limit costs no allocation per write.
	replaced *pendingWrite
	// n, on the newest write of a chain, is how many writes the chain holds,
	// that one included. It is not kept up to date on the others.
	n int
	// shed, on the oldest write of a chain, is whether earlier writes of the
	// key, which L2 does not have either, were let go to keep the chain
	// within Store.keep. A flush that drops this write, and so every write
	// ahead of it, reports them as lost.
	shed bool
	// shedExpiryOf, on a shed write where all that was let go is a delete a
	// read recorded for the expiry of the write numbered shedExpiryOf, is
	// that number, and it is zero on every other write. A flush that drops
	// that write takes the delete away with it ([Store.written]), so it takes
	// the mark away as well: the delete let go was one the drop would have
	// taken, and letting it go lost nothing.
	shedExpiryOf uint64
	// expiryOf, on a waiting delete a read recorded because the waiting write
	// numbered expiryOf had expired ([Store.expirePending]), is that number:
	// a flush that drops that write takes the delete away with it. It is zero
	// on every other write.
	expiryOf uint64
}

// op is the operation a write is: a delete or a set.
func (w pendingWrite) op() iqkvs.Operation {
	if w.deleted {
		return iqkvs.OpDelete
	}
	return iqkvs.OpSet
}

// list is w's chain, newest first, as copies.
func (w pendingWrite) list() []pendingWrite {
	out := make([]pendingWrite, 0, max(w.n, 1))
	for cur := &w; cur != nil; cur = cur.replaced {
		out = append(out, *cur)
	}
	return out
}

// over is w's chain with older's after its last write, kept within keep: the
// writes of a key recorded while a flush had older, newest first, and then
// older and what it kept, which are older than all of them. Where the newer
// writes have already let writes go to stay within keep, older goes too,
// being older still.
func (w pendingWrite) over(older pendingWrite, keep int) pendingWrite {
	newer := w.list()
	if last := &newer[len(newer)-1]; last.shed {
		last.shedExpiryOf = 0
		return *chained(newer)
	}
	return *chained(within(append(newer, older.list()...), keep))
}

// within is writes, newest first, without those beyond the keep newest, whose
// oldest kept one is then marked shed ([pendingWrite.shed]).
func within(writes []pendingWrite, keep int) []pendingWrite {
	if len(writes) <= keep {
		return writes
	}
	letGo(&writes[keep-1], writes[keep:])
	return writes[:keep]
}

// letGo marks tail, which is to be the oldest write of its chain, as having
// let gone go, newest first. The mark carries the number of the write whose
// expiry gone stands for where gone is one delete a read recorded for an
// expiry and nothing had been let go before it; otherwise it carries none.
func letGo(tail *pendingWrite, gone []pendingWrite) {
	tail.shedExpiryOf = 0
	if len(gone) == 1 && !gone[0].shed && !tail.shed {
		tail.shedExpiryOf = gone[0].expiryOf
	}
	tail.shed = true
	tail.replaced = nil
}

// chained links copies of writes, newest first, into a chain, and returns its
// newest, or nil where writes is empty.
func chained(writes []pendingWrite) *pendingWrite {
	var next *pendingWrite
	for _, w := range slices.Backward(writes) {
		w.replaced = next
		w.n = 1
		if next != nil {
			w.n += next.n
		}
		next = &w
	}
	return next
}

// Wrap returns a store that reads L1 first and falls through to L2.
//
// Both tiers are borrowed. [Store.Close] leaves both open, stops whatever this
// wrapper started, and under [WriteBack] flushes what L1 still holds.
//
// It panics when it is given no L1 or no L2, one store as both, or
// [WithWatchInvalidation] over an L2 that does not watch, because each is a
// programming error and finding it at the first operation would be worse.
// [Open] returns the same refusals as errors.
func Wrap(l1, l2 iqkvs.Store, opts ...Option) *Store {
	s, err := build(l1, l2, driverutil.Borrowed, opts)
	if err != nil {
		var c *configError
		if errors.As(err, &c) {
			panic(c.msg)
		}
		panic(err.Error())
	}
	return s
}

// Open builds both tiers from connection strings and returns a tier over them.
//
// Both tiers are owned: [Store.Close] closes each and joins what they refused.
//
// Where the tiers or the options cannot make a tier, as where [Wrap] would
// panic, Open returns an error, an [iqkvs.OpError] for [iqkvs.OpOpen] that is
// never to be retried and wraps [iqkvs.ErrUnsupported] for an L2 that cannot
// watch and [iqkvs.ErrInvalidArgument] otherwise. Whatever it fails on, it
// closes what it built first: a constructor that returns an error and leaves
// backends open has leaked them somewhere the caller cannot see. It panicked
// on those, after building both tiers, and closed neither.
func Open(ctx context.Context, l1, l2 string, opts ...Option) (*Store, error) {
	var first, second iqkvs.Store
	var store *Store
	defer func() {
		// Deferred, so that a panic in build closes them as well as an error
		// does.
		if store == nil {
			closeBuilt(first, second)
		}
	}()
	first, err := dsn.Open(ctx, l1)
	if err != nil {
		// The connection string is not in the message: it carries credentials
		// often enough that printing one is a leak.
		return nil, fmt.Errorf("iqkvs/tiered: opening L1: %w", err)
	}
	second, err = dsn.Open(ctx, l2)
	if err != nil {
		return nil, fmt.Errorf("iqkvs/tiered: opening L2: %w", err)
	}
	store, err = build(first, second, driverutil.Owned, opts)
	return store, err
}

// closeBuilt closes each store Open built, once, for an Open that failed. Its
// failures are not returned: the caller is told why Open failed, and a store
// that refuses to close has nothing more a caller could do with it.
func closeBuilt(stores ...iqkvs.Store) {
	for i, s := range stores {
		if s != nil && !slices.Contains(stores[:i], s) {
			_ = iqkvs.Close(s)
		}
	}
}

// configError is a pair of tiers, or a set of options, that no tier can be
// built over. Its message is what [Wrap] panics with, and it wraps the
// sentinel the error model gives such a refusal, so that [errors.Is] finds
// that through what [Open] returns.
type configError struct {
	msg      string
	sentinel error
}

func (e *configError) Error() string { return e.msg }
func (e *configError) Unwrap() error { return e.sentinel }

// refuse is the error a constructor gives a tier it cannot build: an open
// that failed, of the kind given and never to be retried.
func refuse(kind iqkvs.ErrorKind, sentinel error, msg string) error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpOpen,
		Driver:    "tiered",
		Kind:      kind,
		Retry:     iqkvs.RetryNever,
		Err:       &configError{msg: msg, sentinel: sentinel},
	}
}

// build is what both constructors do once ownership is settled, or the
// refusal of what no tier can be built over, which [Wrap] panics with and
// [Open] returns.
func build(l1, l2 iqkvs.Store, own driverutil.Ownership, opts []Option) (*Store, error) {
	switch {
	case l1 == nil:
		return nil, refuse(iqkvs.KindInvalid, iqkvs.ErrInvalidArgument, "iqkvs/tiered: a tier requires an L1 store")
	case l2 == nil:
		return nil, refuse(iqkvs.KindInvalid, iqkvs.ErrInvalidArgument, "iqkvs/tiered: a tier requires an L2 store")
	case l1 == l2:
		return nil, refuse(iqkvs.KindInvalid, iqkvs.ErrInvalidArgument,
			"iqkvs/tiered: L1 and L2 are the same store, which is a cache in front of itself")
	}

	var o Options
	for _, fn := range opts {
		fn(&o)
	}
	if o.FillTimeout <= 0 {
		o.FillTimeout = DefaultFillTimeout
	}
	if o.WriteBackLimit <= 0 {
		o.WriteBackLimit = DefaultWriteBackLimit
	}
	// Asked before anything is started, so that a refusal leaves nothing
	// running.
	l2f := iqkvs.FeaturesOf(l2)
	l2w, l2Watches := l2f.Watcher()
	if o.watchL2 && !l2Watches {
		return nil, refuse(iqkvs.KindUnsupported, iqkvs.ErrUnsupported,
			"iqkvs/tiered: WithWatchInvalidation needs an L2 that watches, and this one does not")
	}

	s := &Store{l1: l1, l2: l2, own: own, opts: o, keys: newKeyLocks(), clock: o.Clock, flushing: make(chan struct{}, 1)}
	if s.clock == nil {
		s.clock = wallClock{}
	}
	s.base, s.cancel = context.WithCancel(context.Background())
	s.l1f = iqkvs.FeaturesOf(l1)
	s.l2f = l2f
	s.l1Resolution = max(iqkvs.Inspect(l1).TTL.Resolution, 0)
	l2d := iqkvs.Inspect(l2)
	s.l2Limits, s.l2TTLMax, s.l2Driver = l2d.Limits, l2d.TTL.Max, l2d.Driver
	s.l2EmptyKey = l2d.Capabilities.Has(iqkvs.CapEmptyKey)
	s.l1Driver = iqkvs.Inspect(l1).Driver
	if o.Write == WriteBack {
		s.pending = map[string]pendingWrite{}
		s.keep = max(o.WriteBackLimit, 2)
	}

	// The feed L2's watch provides is built before the descriptor, which
	// describes the tier by the feed it has: built after, it left a tier that
	// watches L2 saying in its notes that nothing but an explicit call
	// invalidates L1.
	if o.watchL2 {
		s.opts.Invalidation = func(ctx context.Context) iter.Seq2[iqkvs.Event, error] {
			return l2w.Watch(ctx, iqkvs.WatchOptions{})
		}
	}

	s.desc = s.describe()
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).Within(s.l2f, 0)

	if s.opts.Invalidation != nil {
		s.startInvalidation()
	}
	return s, nil
}

// describe is the descriptor, and the reason this shape has a checkpoint of its
// own.
//
// It is not an intersection, and reaching for [iqkvs.IntersectDescriptors] here
// produces a store that is refused for no reason. Under write-through and
// write-around, retention is L2's and not the weaker of the two: a tier over an
// evicting L1 and a non-evicting L2 loses nothing, because an L1 entry going
// away is a cache miss and a refill, and an intersection would set MayEvict on
// the disagreement. That is exactly what [iqkvs.Require] with NoEviction fails
// on, and worse, kvtest.ContractOf turns MayEvict into the licence that a value
// which disappeared without being deleted is not necessarily a defect, which is
// the one defect a read-through tier must not have. The intersection would
// excuse the failure this store's tests exist to catch. Durability is L2's
// under those two policies for the same reason.
//
// Under write-back a write has reached L1 and not L2 until it is flushed, and
// its lasting copy is L2's after the flush, so neither tier's promise alone
// covers it and retention and durability are the weaker of the two tiers' (see
// below). Durability's rule is the intersection's; retention's is
// weakerRetention and not the intersection's, which would turn a tier that said
// nothing into one that may evict. Durability is no better than ProcessLocal
// whatever the tiers are, because a delete waiting for the flush is recorded
// in this process's memory and nowhere else. An invalidation feed makes
// retention MayEvict whatever the tiers promise, because it removes values
// waiting for the flush from L1, and a read of one before the flush forgets it
// and the flush then leaves it out.
//
// What the two tiers promise is what a write gets only because nothing else
// this store does loses one. A fill or an expiry call could overwrite or
// remove a waiting write in L1, a DeletePrefix over an L1 that cannot delete
// by prefix could empty L1 of one, a read could forget one L1 still had, two
// flushes could reach L2 in the wrong order, a write could record itself
// after Close had flushed, and a Clear that failed could discard every
// waiting write. Each of those is closed (keylock.go, readWaiting,
// flush, deletePrefixEmptyingL1, recordPending, clearL2), and the ways a
// waiting write can still leave L1 are listed on forgetPending: each is the
// caller's own doing or is in this descriptor.
//
// One of them is a write the flush drops because L2 refused it for good. The
// refusals L2's descriptor predicts, of a key beyond its key limit or empty
// where it offers no empty key, a delete's included, of a value beyond its
// value limit, of an expiry longer than its longest and of an expiry where it
// takes none, are made before the write is acknowledged
// (refuseWhatL2CannotHold). A refusal left for the flush is one L2's
// descriptor does not predict: of a key carrying bytes an L2 without binary
// keys refuses, which bytes the descriptor does not say, and this floor lacks
// binary keys as well, or of a write inside every limit L2 publishes. The
// flush drops a write whose refusal L2's driver classifies as one retrying
// cannot help, and takes that classification as given (refusedForGood), so
// where a driver gives it to a refusal that clears, the flush drops a write L2
// would take once the refusal had cleared; a refusal the driver classifies as
// one a retry may help, or as ambiguous, waits until L2 takes the write. It
// reports each dropped write, and writes in its place the newest of the writes
// that one replaced while they waited that L2 takes (flushKey), dropping and
// reporting each L2 refuses for good as well, so a drop takes away only
// writes L2 refused and the flush reported, as under write-through, where a
// refused write leaves what the one before it wrote. The notes state it,
// whether or not the refusal would clear, and what the flush does, which is
// what the write-back publishing rules's reconsideration trigger asks of a path that loses a waiting
// write if retention is to stay what the tiers promise. Dropped with nothing
// written in its place, a refused write took with it the write it had
// replaced, which nothing reported; kept one deep, where L2 refused both a
// key's newest write and the one it kept, a still earlier write was lost.
//
// So the floor is L2's descriptor, with write-back's two fields set on it
// before the rebuild. [iqkvs.ApplyRebuild] measures what its Limits and Mutate
// hooks do against the floor and refuses a hook that adds a capability or
// raises a support level, consistency, durability, atomicity or a limit. It
// therefore checks the limits and the consistency cap below, and it cannot
// check anything set on the floor itself; it does not look at retention at
// all. That write-back's two fields promise no more than L2 does is
// weakerRetention's and [iqkvs.WeakerDurability]'s doing: the first gives
// no-eviction only where both tiers promise it, and the second is never
// stronger than either tier's.
func (s *Store) describe() iqkvs.Descriptor {
	l1 := iqkvs.Inspect(s.l1)
	l2 := iqkvs.Inspect(s.l2)

	floor := l2.Clone()
	if s.opts.Write == WriteBack {
		// Until it is flushed an acknowledged write has reached L1 and not
		// L2, and after the flush its lasting copy is L2's, because L1's is a
		// cache entry whose loss costs a refill. So the tier keeps a write no
		// better than the weaker of the two keeps it, and each of these is
		// the weaker of the two tiers'.
		//
		// The weaker and not L1's. Both are set on the floor, which is what the
		// rebuild measures a raise against, so a raise here is one it cannot
		// see: taking L1's published whatever L1 promised over an L2 that
		// promised less or nothing, and a write-back tier passed the Require
		// that write-through over the same two tiers failed.
		floor.Retention = weakerRetention(l1.Retention, l2.Retention)
		floor.Durability = iqkvs.WeakerDurability(l1.Durability, l2.Durability)

		// And never better than this process's memory, whatever the tiers
		// are. A delete waiting for the flush has removed the key from L1
		// and nothing else: L2 still holds the value, and the one record
		// that it should not is the pending map. A process that ends before
		// the flush leaves L2's value to be read again, so what a write has
		// reached when it returns is this process, which is ProcessLocal.
		// Unknown stays unknown, because WeakerDurability keeps it.
		floor.Durability = iqkvs.WeakerDurability(floor.Durability, iqkvs.ProcessLocal)

		if s.opts.Invalidation != nil {
			// A feed, L2's watch among them, removes L1 entries: each key it
			// reports, and every key on a reset, a lag, a required resync or
			// a failure. A value waiting for the flush that L1 no longer has
			// is taken to be gone, as one L1 evicted is, so a read before the
			// flush forgets it and the flush leaves it out. That is this
			// store discarding an acknowledged write by itself, whatever the
			// tiers promise.
			floor.Retention = iqkvs.MayEvict
		}
	}

	drop := Dropped | s.droppedByPolicy(l1, l2)
	return iqkvs.ApplyRebuild(floor, iqkvs.Rebuild{
		Wrapper: "tiered",
		Drop:    drop,
		// Over what survives the drop, because a downgrade of a capability
		// the rebuild has just removed is a statement about something that is
		// not there, and ApplyRebuild panics on it rather than ignoring it.
		Downgrade: weakened(floor, floor.Capabilities&^drop),
		Limits: func(lim iqkvs.Limits) iqkvs.Limits {
			// A value is written to both tiers, so it must fit in both.
			return iqkvs.Limits{
				MaxKeyBytes:     smaller(lim.MaxKeyBytes, l1.Limits.MaxKeyBytes),
				MaxValueBytes:   smaller(lim.MaxValueBytes, l1.Limits.MaxValueBytes),
				MaxBatchOps:     smaller(lim.MaxBatchOps, l1.Limits.MaxBatchOps),
				MaxBatchBytes:   smaller(lim.MaxBatchBytes, l1.Limits.MaxBatchBytes),
				MaxTxnOps:       lim.MaxTxnOps,
				MaxEntries:      lim.MaxEntries,
				ConfigDependent: lim.ConfigDependent || l1.Limits.ConfigDependent,
			}
		},
		Mutate: func(d *iqkvs.Descriptor) {
			// Never global linearizability, whatever the tiers are. None of
			// the four invalidation mechanisms is both exact and synchronous,
			// so a read served by L1 may precede L2's last write by however
			// long the mechanism takes.
			//
			// Capped, and never raised: a tier that promises nothing about
			// consistency still promises nothing through this wrapper, which
			// is what the weaker of the two means. Raising unknown to eventual
			// was once written here. The rebuild measures against L2's
			// descriptor and refuses a wrapper that adds a promise, so Wrap
			// panicked whenever L2 published no consistency; over an L1 that
			// published none it published eventual, a promise L1 never made.
			d.Consistency = min(iqkvs.WeakerConsistency(l1.Consistency, l2.Consistency), iqkvs.Eventual)
			d.Notes = append(d.Notes, s.notes(l1, l2)...)
		},
	})
}

// weakerRetention is the retention of a store that holds each value first in
// one of two stores and then in the other, which is what write-back does: L1
// alone holds a write until the flush, and L2 after it.
//
// It is not [iqkvs.IntersectDescriptors]' rule, which sets [iqkvs.MayEvict] on
// any disagreement and so turns a store that said nothing into one that says
// something. A promise not to evict survives only if both make it, and
// otherwise the pair has what the other one said; a store that may evict
// makes the pair one that may; and two that disagree about anything else leave
// the pair saying nothing.
func weakerRetention(a, b iqkvs.Retention) iqkvs.Retention {
	switch {
	case a == b:
		return a
	case a == iqkvs.NoEviction:
		return b
	case b == iqkvs.NoEviction:
		return a
	case a == iqkvs.MayEvict || b == iqkvs.MayEvict:
		return iqkvs.MayEvict
	default:
		return iqkvs.RetentionUnknown
	}
}

// droppedByPolicy is what the write policy, and what L1 cannot do, take away
// on top of [Dropped].
//
// Under write-back a write lives in L1 until it is flushed, so every operation
// whose result depends on what L2 currently holds is wrong: an increment
// applied to L2 would miss the pending writes, and a compare-and-swap would
// compare against a value the tier has already superseded.
func (s *Store) droppedByPolicy(l1, l2 iqkvs.Descriptor) iqkvs.Capability {
	var drop iqkvs.Capability
	if s.opts.Write == WriteBack {
		drop |= iqkvs.CapCounter | iqkvs.CapConditional | iqkvs.CapVersion |
			iqkvs.CapValueCAS | iqkvs.CapSwap | iqkvs.CapTxn | iqkvs.CapAtomicBatch
		// And watching, which is the one an enumeration's trick does not
		// rescue. A scan can flush before it starts; a subscription cannot,
		// because the writes it is supposed to report are the ones made after
		// it began, and under this policy those are in L1. L2's feed would
		// report each of them at a flush rather than at the write, in a batch,
		// in the wrong order, and not at all for a write that is still
		// waiting.
		drop |= iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev
	}
	// A key or a value shape L1 cannot hold is one this tier cannot hold,
	// because every value it serves has been through L1.
	for _, c := range []iqkvs.Capability{iqkvs.CapEmptyKey, iqkvs.CapBinaryKey} {
		if l2.Capabilities.Has(c) && !l1.Capabilities.Has(c) {
			drop |= c
		}
	}
	// And the removals L1 cannot make. Clear empties L1, and DeletePrefix
	// removes the prefix from L1 by L1's own prefix delete or by emptying it.
	// Over an L1 that could do neither, each removed keys from L2, reported
	// success, and left L1 serving them for as long as it kept them, under
	// every policy; a caller who is refused can at least see why.
	_, l1Prefix := s.l1f.PrefixDeleter()
	if _, l1Clear := s.l1f.Clearer(); !l1Clear {
		drop |= iqkvs.CapClear
		if !l1Prefix {
			drop |= iqkvs.CapPrefixDelete
		}
	}
	return drop
}

// weakened is what survives being answered by a cache in front of a store.
func weakened(floor iqkvs.Descriptor, surviving iqkvs.Capability) map[iqkvs.Capability]iqkvs.SupportLevel {
	out := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for _, c := range []iqkvs.Capability{iqkvs.CapScan, iqkvs.CapWatch, iqkvs.CapClear, iqkvs.CapFlush} {
		// A capability a tier publishes as Unknown is already weaker than
		// EmulatedWeak, and ApplyRebuild panics on a raise, so it keeps its
		// level.
		if surviving.Has(c) && floor.SupportFor(c) > iqkvs.EmulatedWeak {
			out[c] = iqkvs.EmulatedWeak
		}
	}
	return out
}

// smaller is the tighter of two published limits, where zero means no known
// limit and is therefore weaker than any number.
func smaller(a, b int) int {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	default:
		return min(a, b)
	}
}

// notes are what the descriptor carries about the tiers.
//
// What each tier actually is goes in here, because a caller who reads eventual,
// volatile and may evict has no way to tell a tiered store from a bad one.
func (s *Store) notes(l1, l2 iqkvs.Descriptor) []string {
	routed := "writes are " + s.opts.Write.String() + ", and every operation whose result depends on the " +
		"value being written over runs on L2 with the L1 entry invalidated"
	if s.opts.Write == WriteBack {
		// Dropped under this policy, not routed: see droppedByPolicy.
		routed = "writes are write-back, and every operation whose result depends on what L2 currently " +
			"holds is dropped, watching among them"
	}
	fills, flight := s.fillNotes()
	out := []string{
		"L1 is " + l1.Driver + " and L2 is " + l2.Driver +
			"; a read is answered by L1 and falls through to L2" + fills,
		routed,
		flight,
	}
	switch {
	case s.opts.Invalidation != nil && s.opts.L1TTL > 0:
		out = append(out, "L1 is invalidated by a feed and bounded at "+s.opts.L1TTL.String())
	case s.opts.Invalidation != nil:
		out = append(out, "L1 is invalidated by a feed, which is exact in what it names and is not synchronous")
	case s.opts.L1TTL > 0 && s.opts.Write == WriteBack:
		out = append(out, "L1 entries filled from L2 are bounded at "+s.opts.L1TTL.String())
	case s.opts.L1TTL > 0:
		out = append(out, "L1 entries are bounded at "+s.opts.L1TTL.String()+", which is how stale a read can be")
	default:
		out = append(out, "nothing invalidates L1 but an explicit call, so a read is stale until somebody says so")
	}
	if _, emptied := s.l1f.Clearer(); s.opts.Invalidation != nil && !emptied {
		out = append(out, "L1 cannot be emptied, so a reset, a lag, a required resync or a failure of the feed "+
			"leaves every L1 entry in place, stale for as long as L1 keeps it")
	}
	if s.opts.Write == WriteBack {
		out = append(out, "until it is flushed an acknowledged write has reached L1 and this process and "+
			"not L2, so this store may lose a write it acknowledged")
		if s.opts.Invalidation != nil {
			out = append(out, "the feed removes from L1 values that are waiting for the flush, and a read of one "+
				"before the flush drops it, so this store may discard a write whatever its tiers promise")
		}
		if s.opts.L1TTL > 0 {
			out = append(out, "a value written through this store stays in L1 under its own expiry and not the "+
				"bound, before the flush and after it, so the bound does not limit how stale a read of it can be")
		}
		out = append(out, "a write whose key is beyond L2's key limit, or empty where L2 takes no empty key, a delete "+
			"included, or whose value is beyond L2's value limit, or whose expiry is longer than L2's longest or where L2 "+
			"takes none, is refused before it is acknowledged, and a write L2 refuses at the flush "+
			"as invalid, unsupported, internal or full and never to be retried, as L2's driver classifies the refusal, "+
			"whether or not the refusal would clear, is dropped, taken out of L1 and reported by that flush as a write "+
			"that did not take effect; "+
			"the newest of the waiting writes of the key it replaced that L2 takes is written in its place, and each "+
			"of those L2 refuses for good as well is dropped and reported too")
		out = append(out, "a key keeps no more waiting writes than the write-back limit, and never fewer than two, "+
			"so where flushes that L2 fails for now leave a key given more writes than that, the oldest are let go, "+
			"and are lost where L2 then refuses for good every write the key kept, which that flush reports")
	}
	return out
}

// Descriptor describes the tier.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns L2, which is what a caller means by the store underneath: it
// is the one that holds the data.
func (s *Store) Unwrap() iqkvs.Store { return s.l2 }

// Tiers returns the cache and the store behind it.
func (s *Store) Tiers() (l1, l2 iqkvs.Store) { return s.l1, s.l2 }

// Close stops what this wrapper started, flushes what write-back is holding,
// and releases the tiers it owns.
func (s *Store) Close() error {
	s.closedFlag.Store(true)
	s.closeOnce.Do(func() {
		var errs []error
		// Flushed before anything is cancelled, because a pending write is an
		// acknowledged write and dropping it on Close would be the loss this
		// policy warns about happening for no reason at all.
		if s.opts.Write == WriteBack {
			errs = append(errs, s.flushPending(s.base))
		}

		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()

		s.cancel()
		s.watching.Wait()
		// Drained rather than abandoned: a fill still running holds a
		// reference to L2 and would outlive a Close that did not wait.
		s.fills.Wait()

		errs = append(errs,
			s.own.Release(func() error { return iqkvs.Close(s.l1) }),
			s.own.Release(func() error { return iqkvs.Close(s.l2) }),
		)
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

// gate decides whether a call may proceed at all.
func (s *Store) gate(op iqkvs.Operation, present bool) error {
	if s.closedFlag.Load() {
		return s.closedErr(op)
	}
	if !present {
		return s.unsupported(op)
	}
	return nil
}

// closedErr reports a call made after Close.
func (s *Store) closedErr(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindClosed,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrClosed,
	}
}

// unsupported reports an operation this shape does not offer.
func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindUnsupported,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrUnsupported,
	}
}
