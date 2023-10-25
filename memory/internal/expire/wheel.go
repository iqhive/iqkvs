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
// earliest is a lower bound on the deadlines inside, not the exact minimum. It
// is lowered when an entry arrives and cleared when the bucket empties, but a
// removal never raises it, because keeping it exact would mean rescanning the
// bucket on every Forget. A bound that is too early makes the caller wake for
// nothing; a bound that is too late makes it sleep through an expiry, so the
// error is deliberately kept on the harmless side.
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
// Insertion is O(1): a deadline is turned into a tick, the tick decides a level
// and a slot by shifting, and the entry is appended there. Expiry is O(1)
// amortised: advancing the clock cascades the slots it crossed down towards the
// lowest level, and an entry is touched at most once per level on its way to
// the bottom. Memory is proportional to the wheel, not to the keys, beyond the
// entries themselves.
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
	if deadline <= 0 {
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

// push appends an entry to a bucket and records where it went.
func (w *Wheel) push(idx int, e wheelEntry) {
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
// Deadlines are positive by the time they reach here, since Record turns
// anything else into a Forget, so truncating division is a floor.
func (w *Wheel) tickFor(deadline int64) int64 {
	return deadline / w.tick
}

// place puts an entry in the level and slot its deadline calls for.
func (w *Wheel) place(e wheelEntry) {
	at := w.tickFor(e.deadline)
	delta := at - w.curTick
	if delta <= 0 {
		w.push(wheelPending, e)
		return
	}

	count := wheelLevels
	for level := 0; level < count; level++ {

		if delta < int64(1)<<((level+1)*wheelSlotBits) {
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
	// A deadline is a Unix time and so is the clock, but nothing stops a caller
	// or a fuzzer handing over a negative one, and shifting a negative tick
	// index would put entries in slots that no advance ever visits.
	now = max(now, 0)

	if !w.started {
		w.started = true
		w.curTick = now / w.tick
		w.restage()
	} else {
		w.advance(now / w.tick)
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
	crossed := (target >> shift) - (from >> shift)
	if crossed <= 0 {
		return
	}
	// Crossing more slots than the level has means the hand went all the way
	// round, so every slot is due to be emptied and there is no point walking
	// the revolutions.
	crossed = min(crossed, wheelSlots)

	base := from >> shift
	for i := int64(1); i <= crossed; i++ {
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
func (w *Wheel) drainPending(now int64, budget int, expire func(key string) bool) int {
	reclaimed, calls := 0, 0
	for i := 0; i < len(w.buckets[wheelPending].entries) && calls < budget; {
		e := w.buckets[wheelPending].entries[i]
		if e.deadline > now {
			// The tick that contains a deadline can begin fractionally before
			// the deadline itself, so an entry arrives here up to a tick early.
			// It stays where it is and is offered again on the next step;
			// reinserting it would only put it back in this same list.
			i++
			continue
		}
		delete(w.index, e.key)
		w.removeAt(wheelPos{bucket: wheelPending, slot: i})
		calls++
		if expire(e.key) {
			reclaimed++
		}
		// The index is not advanced: the entry moved into this slot by the
		// removal has not been looked at yet.
	}
	return reclaimed
}

// next reports the earliest deadline the wheel knows of.
//
// The moment it reports is one the wheel will act on: a step at that moment
// finds the hand at or past the tick holding the entry, so the entry is in the
// pending list and its exact deadline has passed. A caller that sleeps until
// next and steps therefore makes progress rather than spinning.
//
// It reads a bound from every bucket rather than tracking a global minimum,
// because a global minimum would have to be recomputed whenever the key holding
// it was forgotten, and that recomputation is the walk the wheel exists to
// avoid. Three hundred and twenty-one contiguous eight-byte reads is a fixed
// cost that does not grow with the number of keys, which is the property that
// matters here.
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
