package memory

import (
	"context"
	"iter"
	"slices"
	"time"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// GetMany reads several keys in one call.
//
// The results come back one per key in the order the keys were given, repeats
// included, so a caller can match a result to its key by position.
//
// It is worth calling on a store far larger than the cache, where a lookup is a
// trip to main memory. What the batch does that a loop over Get cannot is build
// its results in a pass of their own: building a result allocates, and an
// allocation between two lookups holds up the second miss while the first is
// still outstanding. So what it buys moves with how much of the store the cache
// holds. It is largest where the lookups miss and there is something to overlap,
// and it falls away to nothing on a store small enough to sit in cache, where
// there are no misses to overlap and the extra passes over the keys are all
// that is left; on a small enough store the passes can cost more than they
// save. No figure for either is given here, because this package's own
// measurements are taken on a machine it shares: criterion 13 is
// provisional in the batch result shape and batched lookup on a reference machine is what settles
// it. The mechanism is in getmany.go.
func (s *store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return s.getMany(ctx, keys, dst)
}

// SetMany stores several items.
//
// A bounded store refuses the items it has no room for rather than evicting to
// make room, exactly as [store.Set] does, and because this batch is not atomic
// the items it did have room for stay written. It stops at the first item that
// will not fit rather than skipping that item and trying the rest, so what was
// written is the prefix of the batch up to that point: a caller who has to know
// what landed can find the boundary, which "everything except the ones that did
// not fit" would not let them do. The refusal is reported as an
// [iqkvs.BatchError] naming the positions from that point on, wrapping the
// capacity error, which is the shape [iqkvs.BatchWriter] asks a partial failure
// to take. A batch that placed nothing returns the capacity error on its own,
// because nothing about it was partial and a caller matching on the same shape
// [store.Set] returns should not have to unwrap for it.
//
// The counters follow: the items written are counted in Sets, announced to
// subscribers and included in BatchKeys, and the whole refusal is one Rejected
// however many positions it names.
func (s *store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.writeMany(ctx, iqkvs.OpSetMany, items, false)
}

// AtomicSetMany stores every item or none.
//
// A bounded store that has room for some of the batch and not all of it
// therefore takes none of it, and the capacity error it returns is the same one
// [store.Set] returns, counted once. Nothing is written, so nothing is counted
// and no subscriber is told anything.
func (s *store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.writeMany(ctx, iqkvs.OpSetMany, items, true)
}

func (s *store) writeMany(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}

	// Every refusal that can be decided from the items alone is decided here,
	// before anything is written, so a batch carrying one oversized key or one
	// negative expiry writes none of it.
	//
	// Capacity is not one of those. Whether an item needs a new entry depends
	// on whether the table already holds the key, which only the table can say
	// and only while it holds the key, so that refusal is taken inside the
	// update below. [store.SetMany] and [store.AtomicSetMany] each say what
	// their form of a batch leaves behind when it is taken.
	for _, it := range items {
		if it.TTL < 0 {
			return iqkvs.ValidateTTL(it.TTL)
		}
		if err := s.validate(op, it.Key, it.Value); err != nil {
			return err
		}
		if err := s.refuseExpiry(op, it.TTL); err != nil {
			return err
		}
	}

	// Every deadline in the batch is measured from one fresh reading of the
	// clock underneath, taken for the first item that carries one, and the
	// batch is decided at that reading, as a single write that carries a
	// deadline is; see [store.updateMeasured]. It is a reading taken during the
	// call, so no item has less time than it asked for from when the call was
	// made. A reading for every item bought nothing more and cost a batch of
	// expiring items a clock read an item.
	// TestABatchReadsTheClockOnceForAllItsDeadlines holds it to the one.
	keys := make([]string, len(items))
	hashes := make([]uint64, len(items))
	values := make([]string, len(items))
	exps := make([]int64, len(items))
	var now int64
	measured := false
	for i, it := range items {
		keys[i] = it.Key
		hashes[i] = s.table.Hash(it.Key)
		values[i] = string(it.Value)
		if it.TTL <= 0 {
			continue
		}
		switch {
		case measured:
			exps[i] = s.expiryFor(now, it.TTL)
		default:
			exps[i], now = s.expiryAndReading(it.TTL)
			measured = true
		}
		s.markExpiryInUse()
	}

	if atomic {
		if err := s.admitAtomicBatch(op, keys, hashes); err != nil {
			return err
		}
	}

	// A batch that will not fit under the bound may not fit only because the
	// store is still holding entries whose deadline has passed. The single-key
	// path answers that by retrying the refusal, which a batch cannot do once
	// it is part applied, so the room is made before the batch starts. It goes
	// through the gate that path's refusals go through, so a bounded store that
	// has ever written one entry with a deadline does not look over every shard
	// for every batch it is given; see [store.reclaimBeforeBound].
	//
	// The keys go with it, and not the length alone, because what the batch is
	// short of is decided by which of them already hold a slot. A batch whose
	// keys are all resident needs no room and reclaims nothing, which is what
	// the same writes done one at a time do.
	//
	// It is inside the whole-store lock taken below, because how short the
	// batch is is read from the count and a replacement in flight has put every
	// place in the store beyond reach; asking then would say the batch was
	// short by the whole of that and send a sweep over every shard to find
	// nothing.

	// The bound is claimed a place at a time rather than asked about a key at a
	// time. Asking answers from the entry count as it stood before the batch,
	// and this loop's entries do not reach that count until the results are
	// walked below, so every key in the batch used to get the same answer and a
	// batch of any size was admitted whole into a store with room for a
	// fraction of it. A claim taken here is visible to the next key, to the
	// next batch and to a single-key write, which claims the same word for the
	// same reason; see [store.reserveEntry].
	//
	// A claim taken here is the entry, on a store with a bound of its own: the
	// results loop below adds nothing for a key it created, because the place
	// it took was counted when it was promised. What is given back at the end
	// is therefore the places the batch promised and did not fill, which is all
	// of them for an atomic batch that was refused and none of them for a batch
	// that was applied whole.
	//
	// A place is claimed for a position whose slot is physically empty and not
	// for one the caller cannot see anything in. The two differ on an entry
	// whose deadline has passed and which no sweep has reached, which such a
	// write reuses, and on the second and later occurrences of a key the batch
	// names more than once, whose slot the first occurrence already took. Both
	// used to claim a place they did not need, and the second put a batch
	// naming one key n times n-1 places over.
	var (
		reserved  int64
		filled    int64
		refusedAt = -1
	)

	// Held for the claiming, the writing and the giving back together, which is
	// once per batch and not once per key. A batch is the one write path that
	// cannot finish its accounting inside the table: it claims per key in
	// there, and only afterwards can it see which of those keys it filled. A
	// load or a clear settling the count between the two would leave the
	// places it gives back describing a store that no longer exists, and
	// holding this stops that rather than narrowing it. It also keeps a batch
	// out of the refusal a replacement hands a writer, which a batch that has
	// part applied cannot simply ask again about; see [store.update].
	s.replacing.RLock()
	mark := s.entries.mark()
	defer func() {
		s.releaseEntries(reserved - filled)
		s.replacing.RUnlock()
	}()

	s.reclaimBeforeBound(keys, hashes)

	// Raised to the store's clock if that has passed the reading, for the
	// reason [store.updateAt] gives.
	at := s.nowIfNeeded()
	if measured {
		at = max(at, now)
	}
	results, err := s.table.UpdateMany(hashes, keys, at,
		func(i int, _ engine.Record, _, present bool) (engine.Record, engine.Action, error) {
			if !present {
				if !s.reserveEntry() {
					refusedAt = i
					return engine.Record{}, engine.ActionNone, iqkvs.ErrCapacity
				}
				reserved++
			}
			return engine.Record{Val: values[i], Exp: exps[i]}, engine.ActionSet, nil
		}, atomic)

	// Walked whether or not the table returned an error, because a non-atomic
	// batch that stopped part way has already written everything before the
	// stop and those writes are owed a count and an announcement. A position
	// the table did not reach is left as the zero result, whose action is
	// [engine.ActionNone], and both calls below ignore it, so this is one loop
	// rather than one per outcome. An atomic batch that failed reached none of
	// them and this loop does nothing at all.
	applied := 0
	for i, r := range results {
		if r.Action == engine.ActionNone {
			continue
		}
		s.notify(mark, keys[i], r)
		s.recordSet(r)
		applied++
		if r.Action == engine.ActionSet && !r.PrevPresent {
			// The place this key was promised is now the slot it occupies, so
			// it is not among the ones given back below.
			filled++
		}
	}
	if err == nil || applied > 0 {
		s.batches.Add(1)
		s.batchKeys.Add(uint64(applied))
	}
	if err == nil {
		return nil
	}
	if refusedAt < 0 {
		return s.tableErr(op, err)
	}

	// One refusal, so one rejection, however many positions had nowhere to go.
	s.rejected.Add(1)
	capacity := s.err(op, iqkvs.KindCapacity, iqkvs.ErrCapacity)
	if applied == 0 {
		return capacity
	}
	refused := make([]int, 0, len(items)-refusedAt)
	for i := refusedAt; i < len(items); i++ {
		refused = append(refused, i)
	}
	return &iqkvs.BatchError{Indexes: refused, Partial: true, Err: capacity}
}

// admitAtomicBatch refuses a batch that no amount of eviction could make room
// for, while nothing has yet been evicted on its behalf.
//
// A table that keeps its own bound makes room for an atomic batch by evicting
// until the batch's new entries fit, and it finds out that they never will by
// running out of entries to evict. What that leaves is an operation which
// reports that it wrote nothing and has emptied the shard it was aimed at: the
// promise an atomic batch makes is that a failure leaves no trace, and an
// eviction is the one thing it cannot put back, because the policy has already
// forgotten the entry. So the impossible batch is recognised here, before the
// first victim is chosen, rather than discovered once there are none left.
//
// A batch of writes is impossible exactly when it would leave one shard holding
// more entries than that shard can hold. Every step of this batch is a write, so
// every distinct key it names is present when it finishes, whether or not the
// key was there before; that count against the shard's capacity is the whole
// test.
//
// The capacities are the bound divided across the shards with the remainder
// spread over the first of them, which is the division [bounded.New] does. The
// table reports the bound and the shard count but not the division, so the
// division is restated here, and
// TestAnAtomicBatchIsMeasuredAgainstTheShardItLandsIn holds the restatement to
// the table from both sides: a batch that exactly fills the larger share must
// be accepted, and one key more into the smaller share must be refused.
func (s *store) admitAtomicBatch(op iqkvs.Operation, keys []string, hashes []uint64) error {
	if s.cfg.Eviction == "" {
		// Nothing here evicts, so no batch can lose an entry it did not write,
		// and the store's own admission gate is what refuses a write it cannot
		// take. Told apart by whether a policy was named rather than by whether
		// a bound was set, which is how the descriptor tells them apart too.
		//
		// It is first because it is free. What follows is not: the traits are
		// built rather than stored, and the evicting table builds its name in
		// them, so asking a store that does not evict would put an allocation
		// on every atomic batch in the package to answer a question its
		// configuration has already answered.
		return nil
	}

	bound := s.table.Traits().MaxEntries
	shards := int64(s.table.Shards())
	if bound <= 0 || shards <= 0 {
		return nil
	}

	base := bound / shards
	if int64(len(keys)) <= base {
		// No shard can be asked for more keys than the whole batch has, so a
		// batch no larger than the smallest share always fits. This is the
		// common case and it costs one comparison rather than a walk.
		return nil
	}

	over := bound % shards
	demand := make(map[int]int64, min(len(keys), int(shards)))
	for _, h := range hashes {
		demand[ihash.Shard(h, int(shards))]++
	}
	for idx, want := range demand {
		capacity := base
		if int64(idx) < over {
			capacity++
		}
		if want <= capacity {
			continue
		}
		// A key this batch writes twice occupies one entry and has been charged
		// for two, so the count above is an over-count. An over-count is safe to
		// accept a batch on and not safe to refuse one on, which is why the
		// repeats are taken out here, for the one shard that looks too full,
		// rather than in the pass above for all of them. Every batch would
		// otherwise pay for a second map to answer a question about repeats
		// almost no batch has.
		if distinctKeysIn(idx, int(shards), keys, hashes) > capacity {
			s.rejected.Add(1)
			return s.err(op, iqkvs.KindCapacity, iqkvs.ErrCapacity)
		}
	}
	return nil
}

// distinctKeysIn counts how many different keys a batch has in one shard.
func distinctKeysIn(shard, shards int, keys []string, hashes []uint64) int64 {
	seen := make(map[string]struct{}, len(keys))
	var n int64
	for i, k := range keys {
		if ihash.Shard(hashes[i], shards) != shard {
			continue
		}
		if _, repeat := seen[k]; repeat {
			continue
		}
		seen[k] = struct{}{}
		n++
	}
	return n
}

// DeleteMany removes several keys.
func (s *store) DeleteMany(ctx context.Context, keys []string) error {
	return s.deleteMany(ctx, keys, false)
}

// AtomicDeleteMany removes every key or none.
func (s *store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return s.deleteMany(ctx, keys, true)
}

func (s *store) deleteMany(ctx context.Context, keys []string, atomic bool) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}

	hashes := make([]uint64, len(keys))
	for i, k := range keys {
		hashes[i] = s.table.Hash(k)
	}

	// Held for the removals and the accounting for them together, for the
	// reason [store.writeMany] holds it: the slots a batch frees are counted
	// from the results it comes back with, which is outside the sections the
	// removals happened in, and a load or a clear settling the count in between
	// would leave those slots given back against a store that no longer exists.
	s.replacing.RLock()
	mark := s.entries.mark()
	defer s.replacing.RUnlock()

	results, err := s.table.UpdateMany(hashes, keys, s.nowIfNeeded(),
		func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		}, atomic)

	// Walked whether or not the table returned an error. A non-atomic batch
	// that stopped part way has already removed everything before the stop, and
	// those slots are free whether or not the caller was told the batch
	// succeeded; leaving them counted is a bounded store refusing writes on
	// room that nobody is using. A position the table did not reach is the zero
	// result, whose action is [engine.ActionNone] and which this ignores.
	var freed int64
	for i, r := range results {
		s.notify(mark, keys[i], r)
		if r.Action == engine.ActionDelete && r.PrevPresent {
			freed++
		}
		if r.PrevFound && err == nil {
			s.deletes.Add(1)
		}
	}
	// One movement for the batch rather than one per key, on a store that keeps
	// a bound; an unbounded store has already had each of these counted by
	// [store.entriesDelta] and there is nothing left here to add.
	if s.gated && freed > 0 {
		s.entries.freed(freed)
	}
	if err != nil {
		return s.tableErr(iqkvs.OpDeleteMany, err)
	}

	s.batches.Add(1)
	s.batchKeys.Add(uint64(len(keys)))
	return nil
}

// Scan yields entries matching o.
func (s *store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := o.Validate(); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := s.refuseScan(o); err != nil {
		return iqkvs.ScanError(err)
	}

	entries := s.collect(o)
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for _, e := range entries {
			if !yield(e, nil) {
				return
			}
		}
	}
}

// Keys yields the keys matching o.
func (s *store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := o.Validate(); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := s.refuseScan(o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	o.Values = false
	entries := s.collect(o)
	return func(yield func(string, error) bool) {
		for _, e := range entries {
			if !yield(e.Key, nil) {
				return
			}
		}
	}
}

// NewIterator returns an iterator over entries matching o.
func (s *store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return nil, err
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	if err := s.refuseScan(o); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(s.Scan(ctx, o)), nil
}

// refuseScan reports the error owed to a caller who has asked an enumeration
// for something this store cannot do, and nil when the options can be served.
//
// One function because Scan, Keys and NewIterator are three doors onto one
// walk, and a refusal standing at one of them is not a refusal. Keys used to
// reach [store.collect] with no check at all, so a reverse enumeration this
// same store refused through Scan came back through Keys, sorted and reversed
// by the front end, from a store whose descriptor offers no ordered scan at
// all. That is the store serving an ordering it says it does not have, which is
// the one thing [orderedScan] exists to stop. NewIterator reached it through
// Scan and so refused, but only from the iterator's Err, which a caller testing
// the error NewIterator returned never saw.
func (s *store) refuseScan(o iqkvs.ScanOptions) error {
	// Once, because both questions below ask it and on an engine whose pointer
	// count is computed rather than constant the answer is an atomic load and a
	// division rather than a field.
	traits := s.table.Traits()

	if o.Direction == iqkvs.Reverse && !orderedScan(s.cfg, traits) {
		// Silently ignoring the request would give results that look right and
		// are not. Asked through [orderedScan] rather than of the trait alone,
		// so that the enumeration a store serves and the ordering its
		// descriptor claims are one answer; see [orderedScan].
		return s.err(iqkvs.OpScan, iqkvs.KindUnsupported, iqkvs.ErrUnsupported)
	}
	if (o.Start != "" || o.End != "") && !orderedScan(s.cfg, traits) {

		return s.err(iqkvs.OpScan, iqkvs.KindUnsupported, iqkvs.ErrUnsupported)
	}
	if o.Cursor != "" {
		// A cursor can only belong to another store because this implementation
		// issues none. Refusing it prevents silently returning the first page.
		return s.err(iqkvs.OpScan, iqkvs.KindUnsupported, iqkvs.ErrUnsupported)
	}
	if o.Consistent {
		// Both halves, because the trait is what the descriptor advertises and
		// the interface is what serves it, and a table that had one without the
		// other would be advertising a walk nothing here can take. Requiring
		// them together is what lets [store.collect] treat the snapshot as
		// present rather than fall back to a live walk and call it consistent.
		if _, ok := s.table.(engine.Snapshotter); !ok || !traits.Snapshot {
			return s.err(iqkvs.OpScan, iqkvs.KindUnsupported, iqkvs.ErrUnsupported)
		}
	}
	return nil
}

// collect materialises the matching entries.
//
// The whole result is built before anything is yielded, so that a slow consumer
// cannot hold a table's internals open while it works. For the copy-on-write
// table that would pin generations; for the striped one it would block writers.
//
// Nothing here sorts. An ordered table has already done the ordering, on the
// writes that changed the set of keys, so a scan of one takes the walk as it
// comes; and a table that does not order is not asked for an order, because
// [store.refuseScan] turns that request away rather than inventing one. The
// front end used to sort every scan of an ordered store and, to make the sort
// meaningful, to disable the stop-at-limit cutoff for it as well, so asking an
// ordered store for its first ten keys walked the whole table into a slice and
// sorted it. That is the opposite of what the order was bought for: the point
// of paying on every write is that a limited read stops early.
//
// An entry's ExpiresAt is its deadline, measured from a fresh reading at the
// write, and the walk is filtered against the store's clock as every read is;
// see [store.GetVersioned] for what that does and does not promise.
func (s *store) collect(o iqkvs.ScanOptions) []iqkvs.ScanEntry {
	now := s.nowIfNeeded()

	limit := o.Limit
	if o.Unbounded {
		limit = 0
	}

	var out []iqkvs.ScanEntry
	visit := func(key string, r engine.Record) bool {
		if o.Prefix != "" && !hasPrefix(key, o.Prefix) {
			return true
		}
		if o.Start != "" && key < o.Start {
			return true
		}
		if o.End != "" && key >= o.End {
			return true
		}

		e := iqkvs.ScanEntry{Key: key, Version: s.version(r.Ver)}
		if o.Values {
			e.Value = []byte(r.Val)
		}
		if r.Exp != 0 {
			e.ExpiresAt = time.Unix(0, r.Exp)
		}
		out = append(out, e)

		// A reverse enumeration wants the largest keys, which an ascending walk
		// reaches last, so it is the one shape that cannot stop early.
		return limit == 0 || o.Direction == iqkvs.Reverse || len(out) < limit
	}

	// A consistent enumeration takes the snapshot's walk, which is the closest
	// walk this package has to the one instant the option asks for and is the
	// walk the option's own documentation describes. It used to take the live
	// walk, which is not close at all: [engine.Traits.RangeIsConsistent] is
	// false for every table here, so a live walk takes each shard's generation
	// as it reaches it and a write into a shard it has already passed is
	// missing from a result that also holds a shard it reached afterwards. A
	// snapshot takes every generation before the first key is yielded, so the
	// window in which the result can straddle two states shrinks from the whole
	// walk to the collection of the pointers.
	//
	// It does not close that window, and nothing here claims it does.
	// [engine.Snapshotter] collects one atomic load per shard in a loop rather
	// than one instant across shards, so a walk can still report a state the
	// store was never in; the store-level probe that measures how often is in
	// the round's report rather than in a comment, because the size of a window
	// belongs to the machine it was measured on. What that leaves is
	// [iqkvs.CapConsistentScan] promising more than any table here delivers,
	// which is a question about the engine seam rather than about this
	// function, and it is written down rather than covered over.
	//
	// The fall back to the live walk cannot be reached, because
	// [store.refuseScan] has already turned away a consistent scan of a table
	// that is not an [engine.Snapshotter]. It is written rather than asserted
	// because a walk is better than a panic in the case that cannot happen.
	switch sn, ok := s.table.(engine.Snapshotter); {
	case o.Consistent && ok:
		view := sn.Snapshot()
		view.Range(now, visit)
		view.Release()
	default:
		s.table.Range(now, visit)
	}

	if o.Direction == iqkvs.Reverse {
		// Reversal rather than a sort, because [store.refuseScan] serves a
		// reverse enumeration only from a store that orders, and such a store
		// has just handed the walk back ascending.
		slices.Reverse(out)
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// DeletePrefix removes every key beginning with prefix.
func (s *store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}

	var keys []string
	s.table.Range(s.nowIfNeeded(), func(key string, _ engine.Record) bool {
		if hasPrefix(key, prefix) {
			keys = append(keys, key)
		}
		return true
	})
	if len(keys) == 0 {
		return nil
	}
	return s.deleteMany(ctx, keys, false)
}

// LenPrefix counts the keys beginning with prefix.
func (s *store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	if err := s.check(ctx, iqkvs.OpLen); err != nil {
		return -1, err
	}
	var n int64
	s.table.Range(s.nowIfNeeded(), func(key string, _ engine.Record) bool {
		if hasPrefix(key, prefix) {
			n++
		}
		return true
	})
	return n, nil
}

// Watch yields events matching o until ctx is cancelled.
//
// # What the stream promises
//
// Every event about one key arrives in the order the store applied the changes
// to that key: a write that overwrote another is never delivered before the one
// it overwrote, and a removal, whether a delete, an expiry or an eviction, is
// never delivered before the write that put the entry there. There is no order
// between keys, because two writers of two different keys are genuinely
// concurrent and any order over them would be invented rather than observed.
//
// A loss is announced. A subscriber that cannot keep up loses its oldest events
// and is handed one [iqkvs.EventLagged] carrying how many were discarded before
// any event that followed the gap, so it learns its view has a hole before it
// acts on what came after. [iqkvs.WatchOptions.Buffer] is how deep that buffer
// is, and it is per subscription: a consumer that is slower than the store
// should ask for a deeper one rather than expect the store to wait for it. A
// subscriber never blocks a writer.
//
// The subscription begins when this returns, not when the sequence is first
// ranged over, and it describes the store from that moment. Keys the store
// already held are not announced, so a removal can be the first and only thing
// heard about such a key. A caller that needs the starting state reads it
// before subscribing and treats an unknown key in a removal as a key it did not
// carry.
//
// The sequence holds the store for as long as the sequence is reachable,
// whether or not anything is ranging over it. A subscriber is a reader of the
// store, and on a store with expiring entries it is the sweeper that produces
// what it reads, so a store whose last handle is dropped while one of its
// sequences is still held is not collected under it, and the backstop that
// stops a store nobody closed waits until the sequence is dropped too. A
// sequence kept and never ranged over keeps the store for as long as it is
// kept, and one turned into a pull iterator by [iter.Pull] and abandoned without
// calling its stop function keeps it for ever, since the iterator's suspended
// goroutine holds it. See [store.releaseOnCollection].
//
// [iqkvs.EventReset] means the contents were replaced wholesale, by a load or a
// Clear, rather than edited. Everything queued behind it is discarded
// with it, because those events describe a store that no longer exists, and the
// per key events of the replacement itself are never sent. A subscriber that
// receives one has to read the store again.
//
// Values travel only when they were asked for.
// [iqkvs.WatchOptions.WithValues] and [iqkvs.WatchOptions.PrevValue] each cost
// a copy per event per write, which is why they are off by default, and what an
// event carries is decided for the subscribers it is about to reach rather than
// for whoever was subscribed a moment earlier.
//
// # What it costs the store
//
// Nothing at all when nobody is watching: the write path checks one atomic and
// builds no event. One subscriber costs a share of every write, on every
// engine, because each write then builds an event and appends it to a queue
// while it still holds the key, so the work is inside the section that
// serialises that key. A second subscriber adds another append per write but
// not another event. A store doing nothing but writes is where that costs most,
// because there is nothing else on the machine's time for it to hide behind.
// The expiry sweeper pays the same way, one event per entry it reclaims, which
// is work a store nobody is watching does not do at all.
//
// It costs a read only where a read takes the lock a write takes, which is a
// property of the engine rather than of watching. On [EngineMutexMap] a read
// takes the writers' own lock, so it waits behind whatever the publication adds
// to the section. On [EngineStriped], which [NewBalanced] builds by default, a
// read takes the shard's read lock, and on [EngineCOW], which [NewReadMostly]
// builds, a read takes no lock at all, so on those the publication is not on
// the reader's path.
//
// How large either of those is depends on the engine, on how much of the work
// is writes, and on how much of the machine is already spoken for, since a
// subscriber is one more goroutine wanting a core. No figure is given here, and
// figures that were here before were each an artefact of the load they were
// taken under. A caller deciding whether a subscriber fits its budget measures
// its own load on its own machine, alternating a watched arm with an unwatched
// one so that whatever else the machine is doing falls on both, and writes down
// the throughput of each arm rather than the ratio between them. Iteration and overflow
// benchmarks answer different questions.
func (s *store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	if err := s.check(ctx, iqkvs.OpWatch); err != nil {
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return s.hub.watch(ctx, o, s)
}

// Len returns the number of live entries.
func (s *store) Len(ctx context.Context) (int64, error) {
	if err := s.check(ctx, iqkvs.OpLen); err != nil {
		return -1, err
	}
	// Counted by walking rather than read from a counter, because a counter
	// would include entries that have expired but not yet been reclaimed, and
	// an expired entry is not there.
	var n int64
	s.table.Range(s.nowIfNeeded(), func(string, engine.Record) bool {
		n++
		return true
	})
	return n, nil
}

// Bytes returns the size of the keys and values held, added together.
//
// It is the whole of what the store is holding, keys included, because that is
// what [iqkvs.Store.Bytes] is: one number for the size of the contents. A
// caller who needs the two apart reads [iqkvs.Stats.KeyBytes] and
// [iqkvs.Stats.ValueBytes], which is where the store reports them separately
// and where the field names say which is which.
//
// It is the physical size, which is the view [store.Stats] takes and not the
// view [store.Len] takes. An entry whose deadline has passed and which no sweep
// has reached is invisible to every operation and its key and value are still
// in memory, so a store can report bytes while Len reports nothing, and the
// difference is what a sweep has yet to reclaim.
func (s *store) Bytes(ctx context.Context) (int64, error) {
	if err := s.check(ctx, iqkvs.OpBytes); err != nil {
		return -1, err
	}
	keys, values := s.table.Bytes()
	return keys + values, nil
}

// Clear removes everything.
//
// The strategy is emptied first and the table second, and that order is not
// arbitrary. A key written between the two is one the strategy has been told
// about and the table has since dropped, so the strategy offers a name nothing
// answers to and drops it, which costs a pass one lookup. The other order loses
// the deadline of a key the table keeps, and a key whose deadline nothing holds
// is a key nothing in the background ever reclaims; see
// [store.markExpiryInUse] for what that shape did the last time it was here.
//
// Clearing without telling the strategy is what this no longer does. A store
// used as a cache that clears between cycles kept one record, and the key
// string with it, for every key it had cleared until that key's deadline came
// round, so the memory the clear was asked for came back in the table and not
// in the strategy. See TestClearingTheStoreEmptiesTheStrategyToo.
func (s *store) Clear(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpClear); err != nil {
		return err
	}

	// A clear is a whole-store replacement, and it takes the whole-store lock
	// for the reason a load does. What is different here is what the count does
	// afterwards, and it is the reason the bar exists at all.
	//
	// Stating that the store now holds nothing is only true of the writes that
	// had finished. It used to be stated regardless, and every write that was
	// between claiming its place and putting its entry in when the clear ran
	// then landed in a table nothing was counting: the store held an entry it
	// had forgotten it was holding, permanently, once per write in flight. On a
	// store bounded at two hundred and fifty-six with sixteen writers creating
	// keys and four hundred clears beside them, that was around two hundred and
	// fifty places lost in every run, and the store went on taking keys long
	// past its bound. It is not repairable from out here: a clear cannot tell a
	// write that landed before it from one that landed after.
	//
	// So it is not repaired, it is prevented. The bar puts every place beyond
	// reach of a claim before the first shard is emptied, and every claim is
	// made inside the section that fills it, so a writer holding a shard either
	// claimed before that shard was emptied, in which case its entry went with
	// the rest, or it is claiming after and is turned away and asks again.
	// There is nothing in flight for the statement to lose.
	s.emptyEverything()

	// No sequence of individual events describes wholesale replacement, so
	// subscribers are told to rebuild rather than given a deletion per key.
	s.hub.publish(iqkvs.Event{Type: iqkvs.EventReset, Time: time.Unix(0, s.clock.NowNanos())})
	return nil
}

// emptyEverything is the replacement itself, held apart so that the lock is
// released by a defer and the reset is published outside it.
func (s *store) emptyEverything() {
	s.replacing.Lock()
	defer s.replacing.Unlock()

	if d := s.sweeping.Load(); d != nil {
		d.reset()
	}
	s.entries.bar()
	s.table.Clear()
	s.entries.settle(0)
}

// Flush is a no-op for the store itself: an in-memory write is as durable as it
// will ever be by the time it returns, and the store buffers nothing of its own
// to push anywhere.
//
// It is not the whole answer for a front end that owns a managed writer, whose
// queue holds writes that were acknowledged and have not been applied.
// [ReadMostly.Flush] and [Balanced.Flush] drain that queue and then come here,
// which is what keeps [iqkvs.CapFlush] honest for a caller holding the portable
// [iqkvs.Store] and unable to reach the queue at all. The two cache front ends
// own no writer, because [Config.Validate] refuses a queue depth alongside an
// eviction policy, so for them this is the whole answer.
func (s *store) Flush(ctx context.Context) error { return s.check(ctx, iqkvs.OpFlush) }

// Ping reports whether the store is usable.
func (s *store) Ping(ctx context.Context) error { return s.check(ctx, iqkvs.OpPing) }

// Stats returns the store's counters.
//
// The write-side figures are this store's own and are counted exactly in every
// mode, because a write is already writing to shared memory and counting it
// costs nothing worth measuring. The read-side figures are whatever
// [Config.Stats] selected: nothing, and [iqkvs.Stats.ReadAccounting] says so;
// every read, counted; or one read in a power of two, multiplied back, and
// [iqkvs.Stats.Sampled] says so. Batches and BatchKeys are where the two meet:
// every write batch is counted here, and the read batches are whatever the mode
// counted, added on by the counters' snapshot.
//
// Entries is the physical count, expired-but-unreclaimed entries included,
// because that is what is occupying memory and what [Config.MaxEntries] is kept
// against. [store.Len] is the visible count, and the difference between the two
// is what a sweep has yet to reclaim; [iqkvs.Stats.Entries] says so where a
// caller reading the field will find it.
func (s *store) Stats() iqkvs.Stats {
	st := iqkvs.Stats{
		Sets:           s.sets.Load(),
		Deletes:        s.deletes.Load(),
		Batches:        s.batches.Load(),
		BatchKeys:      s.batchKeys.Load(),
		Expired:        s.expired.Load(),
		Rejected:       s.rejected.Load(),
		Entries:        s.table.Len(),
		SweepRuns:      s.sweepRuns.Load(),
		SweepReclaimed: s.sweepReclaimed.Load(),
	}
	// After the writes and the write batches, because the snapshot takes the
	// read-write ratio against the writes it finds and adds the read batches
	// to the batches it finds; see [memstats.Counters.Snapshot].
	s.counters.Snapshot(&st)

	watchers, delivered, dropped := s.hub.counts()
	st.Watchers = watchers
	st.EventsDelivered = delivered
	st.EventsDropped = dropped

	// Reported as the two numbers they are. The seam used to hand back one
	// total and this assigned it to ValueBytes, so a caller sizing a cache of
	// values was given the keys as well and a caller reading KeyBytes was given
	// nothing at all by a store holding a hundred entries. Both are the
	// physical size, as Entries is, and [iqkvs.Stats.KeyBytes] says so where a
	// caller reading the field will find it.
	st.KeyBytes, st.ValueBytes = s.table.Bytes()

	// Rejected is already set above from what this front end refused before the
	// table was ever asked: the admission gate, and the batch no eviction could
	// have made room for. A table that also refuses adds its own count to it,
	// which is why nothing is done to the field here. Adding the field back to
	// itself around this call, to compensate for the one table that used to
	// assign it, doubled it on the sixteen that leave it alone.
	s.table.Stats(&st)
	return st
}

// Close releases the store: it stops the goroutines the store started, waits
// for them, and ends every subscription. Operations after it return
// [iqkvs.ErrClosed], and a second call does nothing.
//
// It is the way to release a store and should always be called. A store that
// is never closed is not leaked for ever, because once nothing can reach it
// the collector stops what it started and frees it; but that happens at a
// moment the collector chooses, if the program lives long enough for it at
// all, and a Watch sequence of the store that is still reachable keeps the
// store reachable too, ranged over or not. It is a backstop for a forgotten
// Close and not a substitute for one. See [store.releaseOnCollection].
func (s *store) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	s.stopSweeper()
	if s.coarse != nil {
		s.coarse.Stop()
	}
	s.hub.close()
	s.table.Close()
	return nil
}
