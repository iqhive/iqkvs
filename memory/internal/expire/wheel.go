package expire

import "time"

// The wheel's shape. Six bits per level and five levels give 64 slots each and
// a horizon of 2^30 ticks, which at the default one millisecond resolution is a
// little over twelve days.
//
// Six bits is the usual choice for a reason: a level's occupancy fits in a
// single machine word, and 64 buckets of 32 bytes is 2 KiB per level, so the
// whole wheel is 10 KiB regardless of how many keys it holds. That fixed cost
// is the trade: it is paid by a store with one expiring key as surely as by one
// with ten million.
const (
	wheelSlotBits = 6
	wheelSlots    = 1 << wheelSlotBits
	wheelSlotMask = wheelSlots - 1
	wheelLevels   = 5
	// wheelPending is the bucket index of the list of entries that are due, or
	// that arrived before the wheel had been told the time.
	wheelPending = wheelLevels * wheelSlots
	// wheelBuckets counts the wheel proper plus that one extra list.
	wheelBuckets = wheelPending + 1
)

// wheelEntry is one key waiting in a bucket.
//
// The deadline is carried alongside the key rather than looked up in the table,
// because the check that a key really has expired has to happen without taking
// the table's lock, and because a bucket is a coarse approximation of a time:
// the entry says exactly when, the bucket only says roughly.
type wheelEntry struct {
	key      string
	deadline int64
}

// wheelPos is where a key currently sits, so that Forget does not have to
// search 321 buckets for it.
type wheelPos struct {
	bucket int
	slot   int
}

// bucket is one slot of one level of the wheel.
//
// For the wheel's own slots, earliest is a lower bound on the deadlines inside
// rather than the exact minimum. It is lowered when an entry arrives and cleared
// when the bucket empties, but a removal never raises it, because keeping it
// exact would mean rescanning the bucket on every Forget. A bound that is too
// early makes the caller wake for nothing; a bound that is too late makes it
// sleep through an expiry, so the error is deliberately kept on the harmless
// side.
//
// A bound left too early costs one wasted wake-up and no more, because the
// moment it names is the moment the hand reaches the slot holding it. An entry
// is filed in a slot the hand has not yet crossed, so the advance that carries
// the hand to that moment gathers the slot, clears the bound and replaces every
// entry against the new time. The answer after that step is computed from
// deadlines that are really there, which is why a forgotten key cannot pin the
// wheel to a moment it will not act on.
//
// The pending list is the exception, since no advance ever gathers it. Its
// bound is the exact earliest deadline it holds, which it can be because that
// list is ordered: see [Wheel.pushPending].
//
// The bound is needed at all because a bucket's own start time is too blunt to
// answer with. A bucket begins at or before every deadline it holds, so the
// start time would serve as a lower bound, but reporting it would wake the
// caller up to a tick early every time. What is recorded here is a deadline the
// wheel actually holds, which is the moment the wheel will act on it.
type bucket struct {
	entries  []wheelEntry
	earliest int64
}

// WheelConfig configures a timing wheel.
type WheelConfig struct {
	// Resolution is the width of one tick. A deadline is filed under the tick
	// that contains it, so a key reaches the pending list at or before its
	// deadline and is offered on the first step at or after it, never sooner.
	// Zero means one millisecond, which puts the horizon at twelve days.
	//
	// It is a tuning knob rather than a correctness one: a coarser tick widens
	// the horizon and shrinks the number of cascades, at the cost of a longer
	// pending list, since a key joins it as soon as the tick containing its
	// deadline begins. Reads enforce expiry against the clock regardless, so no
	// resolution can make an expired key visible.
	Resolution time.Duration
}

// Wheel is a hierarchical timing wheel.
//
// Insertion into the wheel proper is O(1): a deadline is turned into a tick, the
// tick decides a level and a slot by shifting, and the entry is appended there.
// Cascading is O(1) amortised: advancing the clock moves the slots it crossed
// down towards the lowest level, and an entry is touched at most once per level
// on its way to the bottom. Memory is proportional to the wheel, not to the
// keys, beyond the entries themselves.
//
// The last hop costs a sift rather than an append, because the pending list is
// ordered so that Step reports a moment it will act on. That is not free and
// the earlier wording here said it was: a sift is logarithmic in the number of
// entries already pending, so it grows with the number of keys whose deadlines
// share a tick, not with the whole key set. On a store where expiries are
// spread the list holds a handful and the sift is nothing; on one where a
// million keys are written with the same time to live in the same millisecond
// they arrive in one tick and the last hop costs log of that.
//
// The alternative was an unordered list, which made the last hop an append and
// made Step report a moment it would not act on, so a caller following the
// documented pattern of sleeping until the reported moment made no progress.
// The sift is the price of the report being true.
//
// Resolution. A deadline is filed under the tick that contains it, one
// millisecond wide by default, so the entry reaches the pending list at or
// before its deadline and is offered on the first step at or after it. Every
// entry is checked against its exact deadline before it is offered, so no tick
// width can make reclamation early, and the moment [Wheel.Step] reports is a
// moment the wheel will act on rather than one it will round away.
//
// Beyond the horizon. A deadline more than 2^30 ticks away, twelve days at the
// default resolution, cannot be addressed by the wheel's five levels. Rather
// than keep a separate overflow list, such an entry is parked in the furthest
// slot of the outermost level and re-examined when the wheel reaches it, which
// is at most one top-level revolution later. If it is still in the future it is
// simply reinserted, so a distant deadline costs one extra reinsertion per
// revolution and can never fire early. Every entry is checked against the exact
// deadline before it is handed to the caller, so no arithmetic here is load
// bearing for correctness.
type Wheel struct {
	// buckets holds the wheel's levels laid out end to end, followed by the
	// pending list. One allocation and one flat index arithmetic beats a slice
	// of slices, which would cost a pointer chase per level on every insert.
	buckets []bucket
	index   map[string]wheelPos
	// scratch is reused across cascades so that advancing the clock does not
	// allocate. A wheel that allocates while it advances allocates most on the
	// stroke where many timers fire at once, which is the worst moment for it.
	scratch []wheelEntry
	tick    int64
	// curTick is the last tick the wheel has advanced through.
	curTick int64
	// started records whether curTick means anything yet. Record is not told
	// the time, so a wheel constructed before the first Step has no idea where
	// its hand is pointing, and entries recorded in that window wait in the
	// pending list until the first Step can place them.
	started bool
}

// NewWheel returns an empty timing wheel.
func NewWheel(cfg WheelConfig) *Wheel {
	tick := int64(cfg.Resolution)
	if tick <= 0 {
		tick = int64(time.Millisecond)
	}
	return &Wheel{
		buckets: make([]bucket, wheelBuckets),
		index:   make(map[string]wheelPos),
		tick:    tick,
	}
}

// Name identifies the strategy.
func (w *Wheel) Name() string { return "wheel" }

// Resolution reports the width of one tick, which is how late reclamation can
// be relative to a deadline.
func (w *Wheel) Resolution() time.Duration { return time.Duration(w.tick) }

// Record notes that a key gained or changed a deadline.
func (w *Wheel) Record(key string, deadline int64) {
	if !hasDeadline(deadline) {
		w.Forget(key)
		return
	}
	w.Forget(key)
	if !w.started {
		// The hand is not set yet, so no slot can be computed. The pending list
		// holds these until the first Step supplies a clock reading.
		w.push(wheelPending, wheelEntry{key: key, deadline: deadline})
		return
	}
	w.place(wheelEntry{key: key, deadline: deadline})
}

// Forget notes that a key was removed or made persistent.
func (w *Wheel) Forget(key string) {
	pos, ok := w.index[key]
	if !ok {
		return
	}
	delete(w.index, key)
	w.removeAt(pos)
}

// push puts an entry in a bucket and records where it went.
func (w *Wheel) push(idx int, e wheelEntry) {
	if idx == wheelPending {
		w.pushPending(e)
		return
	}
	b := &w.buckets[idx]
	b.entries = append(b.entries, e)
	b.earliest = earlierDeadline(b.earliest, e.deadline)
	w.index[e.key] = wheelPos{bucket: idx, slot: len(b.entries) - 1}
}

// removeAt drops the entry at a position by moving the bucket's last entry into
// its place, which keeps removal O(1) at the cost of reordering the bucket.
//
// The caller has already removed the key from the index, since the moved entry
// may belong to the same key only when the caller is putting it somewhere else.
func (w *Wheel) removeAt(pos wheelPos) {
	if pos.bucket == wheelPending {
		w.removePendingAt(pos.slot)
		return
	}
	b := &w.buckets[pos.bucket]
	last := len(b.entries) - 1
	if pos.slot != last {
		moved := b.entries[last]
		b.entries[pos.slot] = moved
		w.index[moved.key] = pos
	}
	b.entries[last] = wheelEntry{}
	b.entries = b.entries[:last]
	if last == 0 {
		// An empty bucket has no deadlines to bound, and clearing the bound
		// here is the only thing that stops it drifting further into the past
		// on every removal.
		b.earliest = 0
	}
}

// pushPending puts an entry into the pending list, which is a binary min-heap
// on deadline rather than the plain slice the wheel's own slots use.
//
// The pending list is the one bucket the wheel is asked about to the nanosecond.
// A slot of the wheel proper is only ever asked whether it holds anything,
// because the hand arriving is what makes its contents due; the pending list is
// asked on every step both what its earliest deadline is and which of its
// entries have reached theirs. A deadline is filed under the tick that contains
// it, so an entry joins this list when its tick begins rather than when its
// deadline passes, and the list therefore holds up to a tick's worth of
// deadlines that have not arrived yet.
//
// Answering either question over an unordered list means walking all of it, and
// that walk was made on every step. It cost two things. A step cost the length
// of the list rather than the budget the caller set, which is measurably
// quadratic in the number of deadlines sharing a tick. And the bound could only
// ever be lowered, since nothing but a walk could establish that the deadline it
// named had been drained or forgotten, so the wheel went on naming a moment it
// would not act on and a caller sleeping until that moment and stepping got
// nothing back and the same moment again.
//
// Ordering answers both in one stroke: the root is the exact earliest deadline,
// and a root that is not due means nothing behind it is due either, so a step
// stops in constant time instead of walking. It is paid for with a sift, which
// is over the deadlines sharing one tick rather than over every key the wheel
// holds.
func (w *Wheel) pushPending(e wheelEntry) {
	b := &w.buckets[wheelPending]
	b.entries = append(b.entries, e)
	if !w.siftUpPending(len(b.entries) - 1) {
		w.setPending(len(b.entries)-1, e)
	}
	w.boundPending()
}

// removePendingAt takes the entry at a position out of the pending heap.
func (w *Wheel) removePendingAt(slot int) {
	b := &w.buckets[wheelPending]
	last := len(b.entries) - 1
	if slot != last {
		b.entries[slot] = b.entries[last]
	}
	b.entries[last] = wheelEntry{}
	b.entries = b.entries[:last]
	if slot < last && !w.siftUpPending(slot) && !w.siftDownPending(slot) {
		// The entry filling the hole came from the end of the heap, so it can
		// belong either above or below where it landed and at most one of the
		// two sifts can move it. If neither did, it belongs exactly where it
		// fell and only the index has to be told that it moved.
		w.setPending(slot, b.entries[slot])
	}
	w.boundPending()
}

// siftUpPending carries an entry towards the root and reports whether it moved.
//
// The entry travels as a hole rather than as a sequence of swaps, so the index
// is written once for each entry that actually moves rather than twice for each
// level crossed. That matters more here than the comparisons do: an index entry
// is a map write against a string key, and the sift is the price the wheel pays
// for the pending list being ordered at all.
func (w *Wheel) siftUpPending(slot int) bool {
	b := &w.buckets[wheelPending]
	e := b.entries[slot]
	moved := false
	for slot > 0 {
		parent := (slot - 1) / 2
		if b.entries[parent].deadline <= e.deadline {
			break
		}
		w.setPending(slot, b.entries[parent])
		slot = parent
		moved = true
	}
	if moved {
		w.setPending(slot, e)
	}
	return moved
}

// siftDownPending carries an entry away from the root and reports whether it
// moved. It travels as a hole for the reason siftUpPending gives.
func (w *Wheel) siftDownPending(slot int) bool {
	b := &w.buckets[wheelPending]
	e := b.entries[slot]
	from := slot
	for {
		left := 2*slot + 1
		if left >= len(b.entries) {
			break
		}
		child := left
		if right := left + 1; right < len(b.entries) && b.entries[right].deadline < b.entries[left].deadline {
			child = right
		}
		if e.deadline <= b.entries[child].deadline {
			break
		}
		w.setPending(slot, b.entries[child])
		slot = child
	}
	if slot == from {
		return false
	}
	w.setPending(slot, e)
	return true
}

// setPending writes an entry into a slot of the pending heap and keeps the
// index pointing at where it ended up, since Forget reaches an entry through
// that index rather than by searching 321 buckets for it.
func (w *Wheel) setPending(slot int, e wheelEntry) {
	w.buckets[wheelPending].entries[slot] = e
	w.index[e.key] = wheelPos{bucket: wheelPending, slot: slot}
}

// boundPending republishes the pending list's bound from its root.
//
// The bound is exact rather than a lower bound, which is what lets a removal
// raise it. That is the whole reason the list is ordered: see pushPending.
func (w *Wheel) boundPending() {
	b := &w.buckets[wheelPending]
	if len(b.entries) == 0 {
		b.earliest = 0
		return
	}
	b.earliest = b.entries[0].deadline
}

// tickFor gives the tick that contains a deadline.
//
// Rounding down rather than up is what keeps the wheel's own answer to "when
// should I next wake?" worth acting on. Rounding up would file an entry under
// the tick after its deadline while [Wheel.next] still reported the deadline
// itself, so a caller that slept until that moment and stepped would find the
// hand one tick short of the entry, reclaim nothing, and be handed the same
// moment back. Nothing is reclaimed early as a consequence, because
// drainPending checks the exact deadline before it offers a key.
//
// The price of rounding down is that an entry joins the pending list when its
// tick begins rather than when its deadline passes, so that list holds up to a
// tick's worth of deadlines that have not arrived. Keeping it ordered is what
// stops those costing a walk on every step: see [Wheel.pushPending].
//
// A deadline is a signed instant, so the division is made a floor by hand.
// Go truncates towards zero, which is a floor above the epoch and a ceiling
// below it, and a deadline filed under the tick after the one containing it is
// a deadline the hand has already passed when the entry arrives. It reaches the
// pending list a tick late, and [Wheel.next] goes on naming the deadline
// itself, so a caller sleeping until that moment steps, reclaims nothing and is
// handed the same moment back. That is the spin the ordering of the pending
// list exists to prevent, reappearing for every store whose clock is set before
// the epoch.
func (w *Wheel) tickFor(deadline int64) int64 {
	tick := deadline / w.tick
	if deadline < 0 && deadline%w.tick != 0 {
		tick--
	}
	return tick
}

// place puts an entry in the level and slot its deadline calls for.
func (w *Wheel) place(e wheelEntry) {
	at := w.tickFor(e.deadline)
	if at <= w.curTick {
		w.push(wheelPending, e)
		return
	}
	// How far away it is, in unsigned arithmetic, because the two tick indices
	// span the whole signed range: a deadline in 2262 and a hand set in 1900
	// are further apart than a signed subtraction can say, and the wrap makes
	// that pair read as due. The subtraction is exact here, since the hand is
	// known to be behind the deadline.
	//nolint:gosec // both operands are tick indices and the difference is taken modulo 2^64, which is exact for at > curTick
	delta := uint64(at) - uint64(w.curTick)
	for level := range wheelLevels {
		if delta < uint64(1)<<((level+1)*wheelSlotBits) {
			slot := int((at >> (level * wheelSlotBits)) & wheelSlotMask)
			w.push(level*wheelSlots+slot, e)
			return
		}
	}
	// Beyond the horizon. The furthest slot of the outermost level is the
	// latest moment the wheel can name, so the entry waits there and is
	// reconsidered when the hand comes round to it.
	const top = wheelLevels - 1
	slot := int(((w.curTick >> (top * wheelSlotBits)) + wheelSlots - 1) & wheelSlotMask)
	w.push(top*wheelSlots+slot, e)
}

// Step advances the wheel to now and reclaims up to budget expired keys.
func (w *Wheel) Step(now int64, budget int, expire func(key string) bool) (int, int64) {
	// The clock reading is taken as it comes. It used to be raised to the epoch
	// first, on the argument that shifting a negative tick index would put
	// entries in slots no advance ever visits, and that is not what a negative
	// index does: an arithmetic shift of one is a floor division and the slot
	// mask takes the low six bits, which name a slot in range whatever the
	// sign. What raising it did instead was hold the hand at the epoch for
	// every store whose clock is set before it, so nothing ever cascaded and
	// every entry that reached the pending list was due at once.
	switch {
	case !w.started:
		w.started = true
		w.curTick = w.tickFor(now)
		w.restage()
	default:
		w.advance(w.tickFor(now))
	}

	reclaimed := 0
	if budget > 0 {
		reclaimed = w.drainPending(now, budget, expire)
	}
	return reclaimed, w.next()
}

// restage places the entries that arrived before the wheel knew the time.
func (w *Wheel) restage() {
	w.gather(wheelPending)
	w.flush()
}

// advance moves the hand to target, cascading every slot it crosses.
//
// The hand is moved before anything is cascaded, so that an entry taken out of
// a level is reinserted against the new time and lands lower down rather than
// back where it started. Levels are drained from the outermost inwards for the
// same reason: an entry cascading from level three must be able to fall through
// level two on the same advance, or a clock jump of an hour would leave it an
// hour late.
func (w *Wheel) advance(target int64) {
	if target <= w.curTick {
		return
	}
	from := w.curTick
	w.curTick = target
	for level := wheelLevels - 1; level >= 0; level-- {
		w.cascadeLevel(level, from, target)
	}
}

// cascadeLevel empties the slots of one level that the advance crossed.
func (w *Wheel) cascadeLevel(level int, from, target int64) {
	shift := level * wheelSlotBits
	// Unsigned for the reason [Wheel.place] gives: the hand may have started
	// before the epoch and ended after it, and the signed difference of two
	// slot indices that far apart wraps into a negative, which reads as a level
	// this advance did not cross and leaves its entries where they are. The
	// caller has already established that the hand moved forwards, so the
	// subtraction below is the true distance.
	//nolint:gosec // both operands are slot indices of a hand that only moves forwards, so the difference is exact
	crossed := uint64(target>>shift) - uint64(from>>shift)
	if crossed == 0 {
		return
	}
	// Crossing more slots than the level has means the hand went all the way
	// round, so every slot is due to be emptied and there is no point walking
	// the revolutions.
	crossed = min(crossed, wheelSlots)

	base := from >> shift
	for i := int64(1); i <= int64(crossed); i++ {
		slot := int((base + i) & wheelSlotMask)
		w.gather(level*wheelSlots + slot)
	}
	// Everything is gathered before anything is replaced, so that an entry
	// reinserted into a slot this level has not reached yet cannot be gathered
	// a second time on the same pass.
	w.flush()
}

// gather empties one bucket into the scratch list.
func (w *Wheel) gather(idx int) {
	b := &w.buckets[idx]
	if len(b.entries) == 0 {
		return
	}
	w.scratch = append(w.scratch, b.entries...)
	clear(b.entries)
	b.entries = b.entries[:0]
	b.earliest = 0
}

// flush replaces every gathered entry, which is where a cascading entry finds
// its new level or falls into the pending list.
func (w *Wheel) flush() {
	for _, e := range w.scratch {
		w.place(e)
	}
	clear(w.scratch)
	w.scratch = w.scratch[:0]
}

// drainPending hands due keys to the caller, up to the budget.
//
// Every entry is checked against its exact deadline before it is offered, so no
// tick width can make reclamation early. Here that check is the root
// comparison: the root is the earliest deadline in the list, so a root that is
// not due settles the whole list in one comparison, and a step costs the budget
// the caller set rather than the length of a list it cannot act on.
func (w *Wheel) drainPending(now int64, budget int, expire func(key string) bool) int {
	b := &w.buckets[wheelPending]
	reclaimed := 0
	for range budget {
		if len(b.entries) == 0 || b.entries[0].deadline > now {
			return reclaimed
		}
		key := b.entries[0].key
		delete(w.index, key)
		w.removePendingAt(0)
		if expire(key) {
			reclaimed++
		}
	}
	return reclaimed
}

// next reports the earliest deadline the wheel knows of.
//
// The moment it reports is one the wheel will act on, which takes two arguments
// because the buckets bound their contents in two different ways. A moment that
// comes from the pending list is the exact deadline of the entry at that list's
// root, and a step at it takes that entry: the list is ordered, so nothing can
// have raised the root's deadline out from under the answer. A moment that
// comes from one of the wheel's own slots may belong to a key that has since
// been forgotten, but it is still a moment the wheel acts at, because the hand
// arriving there gathers the slot and replaces its contents against the new
// time. The step reclaims nothing and the answer after it is computed from
// deadlines that are really there, so the caller is moved on rather than handed
// the same moment for ever.
//
// It reads a bound from every bucket rather than tracking a global minimum,
// because a global minimum would have to be recomputed whenever the key holding
// it was forgotten, and that recomputation is the walk the wheel exists to
// avoid. Three hundred and twenty-one contiguous eight-byte reads is a fixed
// cost that does not grow with the number of keys, and that is true of this
// function whatever the pending list costs a write.
func (w *Wheel) next() int64 {
	var best int64
	for i := range w.buckets {
		best = earlierDeadline(best, w.buckets[i].earliest)
	}
	return best
}

// Reset returns the wheel to its empty state, including forgetting the time, so
// that a reused wheel does not cascade against a clock reading from before the
// table was cleared.
func (w *Wheel) Reset() {
	for i := range w.buckets {
		clear(w.buckets[i].entries)
		w.buckets[i].entries = w.buckets[i].entries[:0]
		w.buckets[i].earliest = 0
	}
	clear(w.index)
	clear(w.scratch)
	w.scratch = w.scratch[:0]
	w.curTick = 0
	w.started = false
}
