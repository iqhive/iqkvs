// Package swiss implements an open-addressed hash table with SWAR group
// probing, the structure two of the read-mostly candidates are built on.
//
// Slots live in groups of eight. Each group carries its eight one-byte control
// values in a single uint64, so a probe loads one word and tests all eight
// slots with a handful of ordinary integer operations and no branches. That is
// what SWAR means here, and it is the whole reason this structure is faster
// than a chained table: a chained table follows a pointer per candidate and
// pays a cache miss for each, while this one rejects seven of eight candidates
// out of a register.
//
// A full control value carries seven bits of the key's hash, so a probe rejects
// about 127 of every 128 non-matching slots without touching the key at all.
// Only a slot whose fingerprint matches costs a comparison, and the group is
// one cache line, so the common lookup touches one line of index and one entry.
//
// # Deletion
//
// Deletion here is backward-shift, not a tombstone. When a slot is emptied and
// its group still admits a probe stop, the slot is cleared outright and the
// group's stale deleted markers are cleared with it; when it does not, the keys
// whose probe sequence runs through the hole are shifted back into it, so the
// hole moves along the cluster to a place where clearing it is safe.
//
// That matters because of the failure mode it avoids. A table that marks a
// removed slot deleted and leaves it there never gets that slot back: a deleted
// slot stops nothing, so every probe that reaches it keeps going. Churn a
// tombstoned table with inserts and deletes at a steady size and the deleted
// markers accumulate without limit, until every probe walks the whole table.
// The keys are few, the lookups are slow, and nothing about the table's size or
// contents explains why. This table does not have that failure mode: markers
// are reclaimed as clusters break up, and the slots in use, live and marked
// together, are held under seven eighths of capacity by an in-place rebuild, so
// probe lengths depend on how full the table is and not on how long it has been
// running. TestChurnDoesNotLengthenProbes is what holds that claim to account.
//
// # What this is not
//
// It is a plain, single-goroutine hash table. It has no locking, no atomics and
// no publication protocol, because the engines built on it supply those: the
// copy-on-write candidates publish a whole table behind a pointer and rebuild
// through [Table.Clone], and a sharded candidate puts one of these under each
// shard lock. Nothing here is safe for concurrent use, and [Table.Clone] is the
// only way to get a second, independent table.
//
// This is the portable version. The vector-instruction variant of the probe is
// a separate criterion, and nothing here is behind a build tag.
package swiss

import "slices"

// cacheLine is the line size this layout packs against.
//
// It is 64 bytes on every 64-bit machine this module supports, and the group is
// built to fill exactly one, so a probe of eight slots touches exactly one line
// and never straddles two.
const cacheLine = 64

// MaxEntries is the largest number of entries a table can hold.
//
// A slot's entry reference is a uint32 because eight of them per group is what
// makes the group fit a cache line, so a table addresses at most 2^32 slots, of
// which the load bound leaves seven eighths usable. The limit is stated and
// enforced rather than assumed unreachable: a table that large is 32 gibibytes
// of index and hundreds more of entries, so nothing will reach it soon, but a
// silently wrapped reference would return another key's value rather than
// fail, and that is not a failure anybody would recognise.
const MaxEntries = maxSlots - maxSlots/8

const (
	// maxSlots is the number of slots a uint32 reference can address.
	maxSlots = 1 << 32
	// maxGroups is that many slots expressed in groups.
	maxGroups = maxSlots / GroupSize
)

// shiftBudget is how many groups a delete will walk while shifting keys back
// into the hole it made.
//
// The shift is what keeps the table free of tombstones, but an unbounded shift
// makes one delete cost the length of the cluster it lands in, and the
// design measures delete latency at the ninety-ninth percentile rather
// than on average. Past the budget the hole becomes a deleted marker instead:
// bounded work now, one marker to reclaim later. Eight groups is 64 slots and
// eight cache lines, which is longer than most clusters at the load this table
// holds itself to, so the budget bounds the worst delete rather than taxing the
// ordinary one. TestABoundedShiftLeavesOnlyTransientMarkers measures how often
// it is actually reached, and what it leaves behind.
const shiftBudget = 8

// group is one probe unit: eight slots described by one control word.
//
// The padding is deliberate. Control word and references come to 40 bytes, and
// a 40-byte group crosses a cache-line boundary half the time, so half of all
// probes would touch two lines to test eight slots. Filling the line costs 24
// bytes per eight entries and buys back a second miss on the read path this
// structure exists to shorten. TestGroupIsOneCacheLine pins it.
type group struct {
	// ctrl holds the group's eight control values, slot i in byte i.
	ctrl uint64
	// ids says which entry each full slot holds. A slot that is not full says
	// nothing: its reference is stale, and the control word is the only thing
	// that decides whether it is read.
	ids [GroupSize]uint32
	_   [cacheLine - 8 - 4*GroupSize]byte
}

// entry is one stored key and value.
//
// Entries are kept in one dense vector rather than in the slots themselves, so
// that a range is a linear walk of live entries, a rebuild never touches a key
// and [Table.Clone] is two slice copies with no rehashing at all. The price is
// the back reference: an entry knows the slot that points at it, because both
// the swap that keeps the vector dense and the shift that keeps the table free
// of tombstones move entries around and have to fix the slot up.
type entry[V any] struct {
	key string
	val V
	// hash is the key's full hash, cached so that a rebuild can place every
	// entry again without hashing a single key, and so that a fingerprint match
	// is confirmed by an integer comparison before a string comparison.
	hash uint64
	// pos is the absolute slot index that holds this entry: group pos/8, slot
	// pos%8.
	pos uint32
}

// Table is an open-addressed hash table from string keys to values of type V.
//
// The zero table is empty and ready to use; the first write allocates. Callers
// supply the hash, because the engines built on this hash a key once per
// operation and pass the result to everything that needs it.
//
// A Table is not safe for concurrent use.
type Table[V any] struct {
	// groups is the index, always a power of two in length so that the group
	// index is a mask rather than a division.
	groups []group
	// entries holds the live entries, densely, in no particular order.
	entries []entry[V]
	// mask turns a hash into a group index.
	mask uint64
	// dead counts the deleted markers, which occupy slots without holding keys
	// and so count against the load bound exactly as live entries do.
	dead int
}

// New returns an empty table sized to hold hint entries without rebuilding.
//
// A hint of zero or less allocates nothing, which is what a table that may
// never be written to should cost.
func New[V any](hint int) *Table[V] {
	t := &Table[V]{}
	if hint > 0 {
		t.rebuild(groupsFor(hint))
		t.entries = make([]entry[V], 0, hint)
	}
	return t
}

// groupsFor returns the power-of-two group count whose load bound admits n
// entries.
func groupsFor(n int) int {
	n = min(n, MaxEntries)
	// The bound keeps an eighth of the slots free, so n entries need n plus a
	// seventh of n slots, and the plus one covers the rounding.
	need := n + n/7 + 1
	groups := 1
	for groups < maxGroups && groups*GroupSize < need {
		groups *= 2
	}
	return groups
}

// maxLoadFor returns how many slots of a table of this many groups may be in
// use, counting deleted markers.
//
// Seven eighths. The eighth left free is what guarantees every probe meets an
// empty slot and stops, and it is why a probe's length depends on the load
// factor rather than on the number of keys.
func maxLoadFor(groups int) int {
	slots := groups * GroupSize
	return slots - slots/GroupSize
}

// slotRef returns the reference a slot stores for the entry at index i.
//
// The range check is not decoration. MaxEntries is exactly what a uint32 slot
// reference can address, and a reference that wrapped would address another
// key's entry and hand back its value rather than fail, which is the kind of
// defect that never surfaces as a crash. grow refuses to build a table that
// large; this is the same limit stated where the narrowing actually happens.
func slotRef(i int) uint32 {
	if i < 0 || i > MaxEntries {
		panic("iqkvs: swiss: entry index past MaxEntries")
	}
	return uint32(i)
}

// slotPos returns the absolute slot index of slot s of group g.
//
// Both operands are masked to the range a position can represent. Neither mask
// can bite on a table this package builds, because grow will not go past
// maxGroups and a slot index always comes from a match word, but a position
// that wrapped would name a slot in another group, and the table would lose the
// entry without saying so.
func slotPos(g uint64, s int) uint32 {
	return uint32(g&(maxGroups-1))*GroupSize + uint32(uint(s)&(GroupSize-1))
}

// groupCount narrows a number of groups, or a distance in groups, to an int.
// Both are bounded by maxGroups, which is far inside an int on the 64-bit
// machines this module supports.
func groupCount(n uint64) int { return int(n & (maxGroups - 1)) }

// Len returns the number of entries in the table.
func (t *Table[V]) Len() int { return len(t.entries) }

// IndexBytes returns what this table's index occupies: its control groups and
// the slice header of its dense entry array.
//
// It excludes the entries themselves, which are the data rather than the
// index. A caller comparing two table designs wants to know what the lookup
// structure costs on top of the records, and reporting the records here would
// make every design look the same.
func (t *Table[V]) IndexBytes() int64 { return int64(len(t.groups)) * GroupBytes }

// Get returns the value stored under key, whose hash is h.
//
// The hash must be the same one every other call for this key passes, or the
// table will not find the entry it stored.
func (t *Table[V]) Get(h uint64, key string) (V, bool) {
	if id, ok := t.find(h, key); ok {
		return t.entries[id].val, true
	}
	var zero V
	return zero, false
}

// Put stores val under key, whose hash is h, and reports the value it replaced.
//
// It panics if the table is already holding [MaxEntries] entries.
func (t *Table[V]) Put(h uint64, key string, val V) (prev V, replaced bool) {
	if id, ok := t.find(h, key); ok {
		e := &t.entries[id]
		prev, e.val = e.val, val
		return prev, true
	}

	// Deleted markers count here as well as live entries, because a marker
	// occupies a slot and lengthens every probe that passes it.
	if len(t.entries)+t.dead+1 > maxLoadFor(len(t.groups)) {
		t.grow()
	}

	pos := t.claimSlot(h)
	t.groups[pos/GroupSize].ids[pos%GroupSize] = slotRef(len(t.entries))
	t.entries = append(t.entries, entry[V]{key: key, val: val, hash: h, pos: pos})

	var zero V
	return zero, false
}

// Delete removes key, whose hash is h, and reports the value it removed.
func (t *Table[V]) Delete(h uint64, key string) (prev V, deleted bool) {
	id, ok := t.find(h, key)
	if !ok {
		var zero V
		return zero, false
	}

	pos := t.entries[id].pos
	prev = t.entries[id].val
	t.removeEntry(id)
	t.clearSlot(pos)
	return prev, true
}

// Range calls fn for every entry until fn returns false.
//
// The order is the order entries happen to sit in the entry vector, which is
// neither insertion order nor key order and changes as keys are removed. The
// callback must not modify the table.
func (t *Table[V]) Range(fn func(key string, val V) bool) {
	for i := range t.entries {
		if !fn(t.entries[i].key, t.entries[i].val) {
			return
		}
	}
}

// RangeFrom calls fn for every entry, beginning at the given position and
// wrapping round once, and reports the position it stopped at.
//
// It is [Table.Range] for a walk that is looking for something rather than
// visiting everything. Such a walk stops as soon as it has what it needs, and
// without this the walk after it pays for the same prefix again; with it, that
// walk begins where the last one stopped. Beginning anywhere costs nothing
// here, because the entries are a dense vector and any position in it is a
// valid place to start.
//
// The position is an index into that vector. Its order is neither insertion
// order nor key order, and it moves as keys are removed, because removing an
// entry puts the last one in its place. So a position is a hint about where to
// resume and never a promise about which entry is there: a caller that must see
// every entry asks for a whole walk rather than trusting one, and a caller
// resuming from a stale position sees a live entry it has seen before or one it
// has not, and never a slot that is not an entry. A position outside the vector
// is treated as the beginning.
//
// The callback must not modify the table, exactly as [Table.Range]'s must not.
func (t *Table[V]) RangeFrom(start int, fn func(key string, val V) bool) (stopped int) {
	n := len(t.entries)
	if n == 0 {
		return 0
	}
	if start < 0 || start >= n {
		start = 0
	}
	i := start
	for range n {
		if !fn(t.entries[i].key, t.entries[i].val) {
			return i
		}
		i++
		if i == n {
			i = 0
		}
	}
	return start
}

// Clone returns an independent copy of the table.
//
// It is two slice copies and no rehashing, because the index refers to entries
// by position and every entry already carries its hash: nothing in either slice
// points at the table it came from. That is what makes this structure usable
// under a copy-on-write engine, where a write clones a whole table, changes the
// copy and publishes it while readers are still reading the original.
//
// The copy is independent as a table. Values are copied as Go values, so a
// value that itself holds a pointer or a slice still shares what it points at,
// exactly as copying a map entry would.
func (t *Table[V]) Clone() *Table[V] {
	return &Table[V]{
		groups:  slices.Clone(t.groups),
		entries: slices.Clone(t.entries),
		mask:    t.mask,
		dead:    t.dead,
	}
}

// groupIndex returns the group a key with hash h probes first.
//
// It uses the bits above the fingerprint's, so that the group index and the
// fingerprint share none: if they shared bits, every key in a group would share
// most of its fingerprint and the fingerprint would reject nothing.
func (t *Table[V]) groupIndex(h uint64) uint64 { return (h >> ctrlBits) & t.mask }

// distance returns how many groups a probe starting at from takes to reach to.
//
// Probing is linear over groups, so this is a modular subtraction, and that is
// the whole reason probing is linear rather than quadratic: the backward shift
// has to ask whether a hole lies on some other key's probe path, and with a
// linear sequence that question is this one subtraction.
func (t *Table[V]) distance(from, to uint64) uint64 { return (to - from) & t.mask }

// find returns the index of the entry stored under key.
func (t *Table[V]) find(h uint64, key string) (id uint32, ok bool) {
	if len(t.groups) == 0 {
		return 0, false
	}

	fp := ctrlFull(h)
	g := t.groupIndex(h)
	for range len(t.groups) {
		w := t.groups[g].ctrl
		for m := matchByte(w, fp); m != 0; m &= m - 1 {
			// The fingerprint matched, so this slot is worth a look. The cached
			// hash rejects the remaining coincidences with one integer
			// comparison, and only then is a key compared.
			ref := t.groups[g].ids[slotIndex(m)]
			if e := &t.entries[ref]; e.hash == h && e.key == key {
				return ref, true
			}
		}
		// An empty slot ends the search: insertion never steps over one, so no
		// later group can hold this key.
		if matchEmpty(w) != 0 {
			return 0, false
		}
		g = (g + 1) & t.mask
	}
	return 0, false
}

// claimSlot marks the first slot a probe for h would reach that holds no key as
// full, and returns its position.
//
// The caller must have made room first: the load bound is what guarantees this
// terminates.
func (t *Table[V]) claimSlot(h uint64) uint32 {
	g := t.groupIndex(h)
	for range len(t.groups) {
		w := t.groups[g].ctrl
		m := matchFree(w)
		if m == 0 {
			g = (g + 1) & t.mask
			continue
		}
		s := slotIndex(m)
		if ctrlAt(w, s) == ctrlDeleted {
			t.dead--
		}
		t.groups[g].ctrl = withCtrl(w, s, ctrlFull(h))
		return slotPos(g, s)
	}
	panic("iqkvs: swiss: no free slot, so the load bound has been broken")
}

// removeEntry takes an entry out of the dense vector by moving the last entry
// into its place, and fixes the slot that pointed at the moved entry.
func (t *Table[V]) removeEntry(id uint32) {
	last := slotRef(len(t.entries) - 1)
	if id != last {
		moved := t.entries[last]
		t.entries[id] = moved
		t.groups[moved.pos/GroupSize].ids[moved.pos%GroupSize] = id
	}
	// Zero the vacated tail rather than just shortening the slice, so that the
	// key and whatever the value holds stop being reachable from this table.
	t.entries[last] = entry[V]{}
	t.entries = t.entries[:last]
}

// clearSlot releases a slot that no longer holds a key.
//
// This is the deletion rule. A hole is safe only where a probe was already
// entitled to stop, which for group probing means a group that already has an
// empty slot: probes stop at the first such group, so nothing beyond it can
// depend on this group looking occupied. Where the group has no empty slot the
// hole is not safe, and the shift moves it somewhere it is.
func (t *Table[V]) clearSlot(pos uint32) {
	g, s := uint64(pos)/GroupSize, int(pos%GroupSize)
	stopsHere := matchEmpty(t.groups[g].ctrl) != 0
	t.groups[g].ctrl = withCtrl(t.groups[g].ctrl, s, ctrlEmpty)

	if stopsHere {
		// Probes already stopped in this group, so its deleted markers were
		// keeping nothing alive. Walking back over them and clearing them is
		// how markers left by an earlier bounded shift are reclaimed.
		t.sweepDeleted(g)
		return
	}
	t.shiftBack(g, s)
}

// shiftBack moves the hole at group g slot s along the cluster until it reaches
// a place where an empty slot is harmless, pulling keys backwards into it.
//
// The rule it maintains is the one probing depends on: between the group a key
// hashes to and the group it sits in, no group has an empty slot. A key found
// in a later group whose probe path runs through the hole may therefore be
// moved into the hole, which both preserves the rule for that key and moves the
// hole to the key's own group, where it is harmless. The walk ends at the first
// group that already had an empty slot, because nothing beyond such a group can
// have a probe path running through anything behind it.
func (t *Table[V]) shiftBack(g uint64, s int) {
	holeGroup, holeSlot := g, s
	q := g
	for range shiftBudget {
		q = (q + 1) & t.mask
		stopsAtQ := matchEmpty(t.groups[q].ctrl) != 0

		for m := matchOccupied(t.groups[q].ctrl); m != 0; m &= m - 1 {
			u := slotIndex(m)
			id := t.groups[q].ids[u]
			home := t.groupIndex(t.entries[id].hash)
			if t.distance(home, holeGroup) >= t.distance(home, q) {
				continue
			}
			t.groups[holeGroup].ctrl = withCtrl(t.groups[holeGroup].ctrl, holeSlot, ctrlAt(t.groups[q].ctrl, u))
			t.groups[holeGroup].ids[holeSlot] = id
			t.entries[id].pos = slotPos(holeGroup, holeSlot)
			t.groups[q].ctrl = withCtrl(t.groups[q].ctrl, u, ctrlEmpty)
			holeGroup, holeSlot = q, u
			// The hole is now in this key's own group, which a probe reaches
			// before it could stop, so the remaining keys here are fine.
			break
		}

		if stopsAtQ {
			t.sweepDeleted(holeGroup)
			return
		}
	}

	// The budget ran out with the hole still somewhere a probe must not stop.
	// A deleted marker says exactly that: no key here, keep going.
	t.groups[holeGroup].ctrl = withCtrl(t.groups[holeGroup].ctrl, holeSlot, ctrlDeleted)
	t.dead++
}

// sweepDeleted clears every deleted marker in a group that has an empty slot.
//
// Such markers keep nothing reachable: a probe stops at this group anyway. This
// is the reclamation half of the deletion rule, and it is why markers left by a
// bounded shift are transient rather than permanent.
func (t *Table[V]) sweepDeleted(g uint64) {
	w := t.groups[g].ctrl
	for m := matchDeleted(w); m != 0; m &= m - 1 {
		w = withCtrl(w, slotIndex(m), ctrlEmpty)
		t.dead--
	}
	t.groups[g].ctrl = w
}

// grow makes room for one more entry.
//
// It doubles only when live entries are what filled the table. When deleted
// markers are, rebuilding at the same size drops all of them and costs no
// memory, which is what stops a table churned at a steady size from growing for
// ever. Rebuilding in place is only allowed well below the load bound, so a
// rebuild is always followed by enough insertions to pay for it.
func (t *Table[V]) grow() {
	groups := max(len(t.groups), 1)
	if (len(t.entries)+1)*2 > maxLoadFor(groups) {
		if groups >= maxGroups {
			panic("iqkvs: swiss: a table cannot hold more than MaxEntries entries")
		}
		groups *= 2
	}
	t.rebuild(groups)
}

// rebuild lays the entries out again in a table of the given number of groups.
//
// No key is hashed and no key is compared: every entry carries its hash, so a
// rebuild is a walk of the entry vector and one probe each. That is what makes
// dropping deleted markers cheap enough to do as a matter of routine.
func (t *Table[V]) rebuild(groups int) {
	if groups < 1 || groups > maxGroups {
		panic("iqkvs: swiss: a table has between one group and maxGroups groups")
	}
	t.groups = make([]group, groups)
	for i := range t.groups {
		t.groups[i].ctrl = emptyWord
	}
	t.mask = uint64(groups - 1)
	t.dead = 0

	for i := range t.entries {
		pos := t.claimSlot(t.entries[i].hash)
		t.groups[pos/GroupSize].ids[pos%GroupSize] = slotRef(i)
		t.entries[i].pos = pos
	}
}

// Metrics reports what the table's occupancy is doing to its probe lengths.
//
// It walks the whole table, so it is a diagnostic for tests, benchmarks and the
// engine's statistics, not something to call per operation. The probe figures
// are counted in groups, because a group is what a probe actually costs: one
// cache line and one word test.
type Metrics struct {
	// Entries is the number of live entries.
	Entries int
	// Deleted is the number of deleted markers occupying slots.
	Deleted int
	// Capacity is the number of slots.
	Capacity int
	// MaxProbe is how many groups the worst-placed key's lookup touches.
	MaxProbe int
	// MeanProbe is how many groups an average successful lookup touches.
	MeanProbe float64
	// MeanMissProbe is how many groups an average lookup of an absent key
	// touches, averaged over every starting group.
	//
	// This is the number a tombstoned table's failure shows up in first, and
	// long before the successful lookups get slower: a deleted marker cannot
	// stop a probe, so unsuccessful lookups lengthen with every marker left
	// behind.
	MeanMissProbe float64
}

// Metrics measures the table's occupancy and probe lengths.
func (t *Table[V]) Metrics() Metrics {
	m := Metrics{
		Entries:  len(t.entries),
		Deleted:  t.dead,
		Capacity: len(t.groups) * GroupSize,
	}
	if len(t.groups) == 0 {
		return m
	}

	var total int
	for i := range t.entries {
		probe := groupCount(t.distance(t.groupIndex(t.entries[i].hash), uint64(t.entries[i].pos)/GroupSize)) + 1
		total += probe
		m.MaxProbe = max(m.MaxProbe, probe)
	}
	if len(t.entries) > 0 {
		m.MeanProbe = float64(total) / float64(len(t.entries))
	}

	var misses int
	for g := range uint64(len(t.groups)) {
		q := g
		for {
			misses++
			if matchEmpty(t.groups[q].ctrl) != 0 {
				break
			}
			q = (q + 1) & t.mask
			if q == g {
				break
			}
		}
	}
	m.MeanMissProbe = float64(misses) / float64(len(t.groups))
	return m
}
