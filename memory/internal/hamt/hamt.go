// Package hamt implements a persistent hash array mapped trie: RM-E in the
// design's register of read-dominated candidates.
//
// The tree branches thirty-two ways. Each node carries a thirty-two bit
// occupancy bitmap and a slice holding one element per set bit, so a node with
// three children costs three slots rather than thirty-two, and the slot for a
// given branch is found by masking the bits below it and counting them. Five
// bits of the hash choose the branch at each level, lowest bits first, so
// thirteen levels consume all sixty-four bits of a hash.
//
// A write copies the nodes from the root to the leaf it changes and shares
// every other node with the tree it came from, then publishes the new root with
// one atomic store. That is the answer to the copy-on-write table's write cost:
// a write there rebuilds a whole shard, so it grows with the store, while a
// write here copies about log32(n) nodes, which for ten million entries is five
// of them. Nothing is ever modified once it is published, so a reader holding
// an old root keeps reading a complete, consistent tree while the tree is
// rewritten underneath it, and a snapshot is one pointer.
//
// # What this design gives up
//
// It pays on the read path, which is the path that matters most in a
// read-dominated engine. A lookup walks a node per level, and each step is a
// dependent load into an unrelated allocation: the address of the next node is
// not known until the current one arrives, so the prefetcher cannot help and
// the levels serialise. A flat table answers the same lookup with one probe.
// This design bets that cheap writes and free snapshots are worth several
// cache misses per read, and the bake-off exists to settle that bet rather than
// to argue it. Nothing here optimises the read path into something that is no
// longer a trie: an engine that is fast because it stopped being what it claims
// to be tells the comparison nothing.
//
// It costs the collector more. A trie is made of pointers, and this one traces
// about 4.9 of them per entry against 2 for a map, so mark time scales worse
// with the number of entries than either shipping engine. [Table.Traits]
// reports the number rather than leaving it in a footnote.
//
// It does not shard, so it does not scale writers. Readers need no lock at all,
// but writers serialise on one mutex, because an update function must be run
// exactly once against the state it decided from, and a compare-and-swap retry
// would run it again. The trade this design makes is in the cost of a write,
// not in how many writes can proceed at once: two cores writing unrelated keys
// contend here and do not in the striped table.
//
// It allocates per write. A write allocates a leaf, one node per level of the
// path and one generation record, where an in-place table allocates nothing.
// Superseded nodes become garbage immediately unless a snapshot holds them, so
// this design converts write cost into allocation rate.
//
// Range visits keys in hash order, which is not any order a caller would
// recognise, so [Table.Traits] does not claim Ordered.
package hamt

import (
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

const (
	// stride is how many bits of the hash each level consumes.
	stride = 5
	// fanout is the branching factor, which is what a stride of five bits
	// selects between.
	fanout = 1 << stride
	// mask extracts one level's index from a shifted hash.
	mask = fanout - 1
	// maxIndexDepth is the deepest level that still has hash bits to index
	// with: level d reads bits d*5 to d*5+4, so level 12 is the last that
	// begins inside a 64-bit hash. A node below it cannot branch on anything,
	// which is why a node at that depth is a collision node and needs no flag
	// to say so.
	maxIndexDepth = (64 - 1) / stride
	// cacheLine is the line size this layout packs against, on the 64-bit
	// platforms this module supports.
	cacheLine = 64
)

// Config configures a trie.
type Config struct {
	// Shards is accepted for uniformity with the other engines and ignored. A
	// persistent trie has no partitions to lock: readers take no lock and
	// writers serialise on the root, so there is nothing for a shard count to
	// divide. [Table.Shards] reports one.
	Shards int
	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher
	// ExpectedEntries is accepted for uniformity and ignored. A trie has no
	// capacity to size in advance: it grows a node at a time as keys arrive.
	ExpectedEntries int
}

// leaf is one stored entry.
//
// The hash is kept beside the key because both the lookup and the split that
// happens when two keys land in one slot need it, and rehashing on a write path
// that has already been given the hash would be work done twice.
type leaf struct {
	hash uint64
	key  string
	rec  engine.Record
}

// child is one occupied slot of a node. Exactly one of its fields is non-nil.
//
// Two typed pointers rather than one interface: an interface is the same two
// words but costs a type comparison on every level of every lookup, and this
// path is walked once per level per read.
type child struct {
	// sub is the subtrie below this slot, when the slot is not a single entry.
	sub *node
	// leaf is the single entry in this slot.
	leaf *leaf
}

// node is one level of the trie.
//
// A node reached below [maxIndexDepth] is a collision node: it holds two or
// more leaves whose keys differ but whose full 64-bit hashes are equal, its
// bitmap is zero and its children are scanned rather than indexed. Depth alone
// says which kind a node is, so neither kind carries a tag.
type node struct {
	// bitmap marks which of the 32 branches are occupied.
	bitmap uint32
	// children holds one element per set bit, in ascending branch order.
	children []child
}

// generation is a published tree together with everything derived from it.
//
// The size and the earliest expiry travel with the root rather than sitting in
// separate atomics because they must agree with it: a snapshot that reported a
// count from a different instant than the tree it reads would be a snapshot of
// nothing in particular.
type generation struct {
	root  *node
	count int64
	// keyBytes and valBytes are the bytes of keys and of values this tree
	// holds, counted apart because the front end reports them as two numbers;
	// see [engine.Engine.Bytes]. They travel with the root for the reason the
	// count does.
	keyBytes int64
	valBytes int64
	minExp   int64
}

// Table is a persistent hash array mapped trie.
type Table struct {
	// published is the current tree. Readers load it and nothing else: no lock,
	// no reference count and no write to shared memory, so the line holding it
	// stays shared and clean however many cores are reading.
	published atomic.Pointer[generation]

	// A whole line of padding, so that the pointer readers load constantly does
	// not share a line with the fields writers change on every write. Without
	// it every write invalidates the readers' line and the lock-free read path
	// loses to a neighbour what it saved by not locking.
	_ [cacheLine - 8]byte

	// mu serialises writers. Readers never take it.
	mu sync.Mutex
	// rev allocates revisions. It is written only under mu.
	rev uint64

	// publications counts published roots, and the three class counters divide
	// them: structural changed which keys exist, payload replaced one entry's
	// record, and meta republished a tree holding the same records, which only
	// the sweeper's expiry hint does. The first difference is this design's
	// advantage stated as a number, because a write here replaces a path and
	// not a segment; the third is there so that a sweep cannot be counted as
	// either kind of write.
	publications atomic.Uint64
	structural   atomic.Uint64
	payload      atomic.Uint64
	meta         atomic.Uint64

	hasher ihash.Hasher

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook

	// Trailing padding, because the writer's fields are one word past a cache
	// line rather than filling one exactly. Without it the eight bytes the hook
	// spilled into would be shared with whatever the allocator places after the
	// table, and every write would dirty that neighbour's line.
	// TestTableSeparatesReadersFromWriters holds the table to a whole number of
	// lines, which is what makes that true.
	_ [cacheLine - 8]byte
}

// New returns an empty trie.
func New(cfg Config) *Table {
	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}
	t := &Table{hasher: h}
	t.published.Store(&generation{root: &node{}})
	return t
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

// lookup walks the trie for a key and returns its leaf, or nil.
//
// This is the whole read path, and it is the cost this design accepts: one
// dependent load per level, each into an allocation the previous load had to
// arrive before the address of could be computed.
func lookup(n *node, h uint64, key string) *leaf {
	for depth := uint(0); ; depth++ {
		if depth > maxIndexDepth {
			// No hash bits remain, so this is a collision node and every leaf
			// in it shares the hash that led here. Only the keys separate them.
			for i := range n.children {
				if l := n.children[i].leaf; l.key == key {
					return l
				}
			}
			return nil
		}

		bit := uint32(1) << ((h >> (depth * stride)) & mask)
		if n.bitmap&bit == 0 {
			return nil
		}
		c := &n.children[bits.OnesCount32(n.bitmap&(bit-1))]
		if c.leaf != nil {
			// The hash is compared first because it rejects a wrong key
			// without touching the key's bytes, which are somewhere else.
			if c.leaf.hash == h && c.leaf.key == key {
				return c.leaf
			}
			return nil
		}
		n = c.sub
	}
}

// Get returns the record for a key.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	l := lookup(t.published.Load().root, h, key)
	if l == nil || l.rec.Expired(now) {
		return engine.Record{}, false
	}
	return l.rec, true
}

// withReplaced returns a copy of the node with one slot changed.
func (n *node) withReplaced(pos int, c child) *node {
	children := make([]child, len(n.children))
	copy(children, n.children)
	children[pos] = c
	return &node{bitmap: n.bitmap, children: children}
}

// withInserted returns a copy of the node with a slot added at pos, and bit set
// in the bitmap.
func (n *node) withInserted(pos int, bit uint32, c child) *node {
	children := make([]child, len(n.children)+1)
	copy(children, n.children[:pos])
	children[pos] = c
	copy(children[pos+1:], n.children[pos:])
	return &node{bitmap: n.bitmap | bit, children: children}
}

// withRemoved returns a copy of the node with the slot at pos dropped, and bit
// cleared in the bitmap.
func (n *node) withRemoved(pos int, bit uint32) *node {
	children := make([]child, len(n.children)-1)
	copy(children, n.children[:pos])
	copy(children[pos:], n.children[pos+1:])
	return &node{bitmap: n.bitmap &^ bit, children: children}
}

// merge builds the subtrie that holds two leaves with different keys.
//
// The two hashes agree on every bit consumed above this depth, so the loop
// descends one level for each further level on which they agree. When they
// agree on all sixty-four, the keys collide fully and the result is a collision
// node. Sixty-four-bit hashes make that vanishingly rare, which is a reason to
// handle it cheaply and not a reason to leave it out: a trie that loses a key
// on a hash collision is wrong rather than fast.
func merge(depth uint, a, b *leaf) *node {
	if depth > maxIndexDepth {
		return &node{children: []child{{leaf: a}, {leaf: b}}}
	}

	ia := (a.hash >> (depth * stride)) & mask
	ib := (b.hash >> (depth * stride)) & mask
	if ia == ib {
		return &node{
			bitmap:   uint32(1) << ia,
			children: []child{{sub: merge(depth+1, a, b)}},
		}
	}

	bitmap := uint32(1)<<ia | uint32(1)<<ib
	if ia < ib {
		return &node{bitmap: bitmap, children: []child{{leaf: a}, {leaf: b}}}
	}
	return &node{bitmap: bitmap, children: []child{{leaf: b}, {leaf: a}}}
}

// assoc returns the trie that results from adding or replacing l in n, and
// whether the key was new.
//
// It copies the nodes on the path it descends and shares everything else, which
// is the whole design: the caller gets a complete new tree without the old one
// having been touched.
func assoc(n *node, depth uint, l *leaf) (*node, bool) {
	if depth > maxIndexDepth {
		for i := range n.children {
			if n.children[i].leaf.key == l.key {
				return n.withReplaced(i, child{leaf: l}), false
			}
		}
		return n.withInserted(len(n.children), 0, child{leaf: l}), true
	}

	bit := uint32(1) << ((l.hash >> (depth * stride)) & mask)
	pos := bits.OnesCount32(n.bitmap & (bit - 1))
	if n.bitmap&bit == 0 {
		return n.withInserted(pos, bit, child{leaf: l}), true
	}

	c := n.children[pos]
	if c.leaf == nil {
		sub, added := assoc(c.sub, depth+1, l)
		return n.withReplaced(pos, child{sub: sub}), added
	}
	if c.leaf.hash == l.hash && c.leaf.key == l.key {
		return n.withReplaced(pos, child{leaf: l}), false
	}
	return n.withReplaced(pos, child{sub: merge(depth+1, c.leaf, l)}), true
}

// dissoc returns the trie that results from removing a key from n.
//
// A node below the root that would be left holding one leaf and nothing else is
// not a node worth walking, so it is replaced in its parent by that leaf, which
// dissoc returns separately because the substitution happens one level up. A
// node left holding nothing at all is dropped. Together those two rules keep
// the trie in the shape an insert would have built, so that a store which has
// been churned reads no more slowly than one that has only ever been filled.
//
// The root is exempt: it is always a node, even when it is empty, because a
// tree has to start somewhere.
func dissoc(n *node, h uint64, key string, depth uint) (replacement *node, pull *leaf, removed bool) {
	if depth > maxIndexDepth {
		for i := range n.children {
			if n.children[i].leaf.key != key {
				continue
			}
			if len(n.children) == 2 {
				return nil, n.children[1-i].leaf, true
			}
			return n.withRemoved(i, 0), nil, true
		}
		return n, nil, false
	}

	bit := uint32(1) << ((h >> (depth * stride)) & mask)
	if n.bitmap&bit == 0 {
		return n, nil, false
	}
	pos := bits.OnesCount32(n.bitmap & (bit - 1))
	c := n.children[pos]

	if c.leaf != nil {
		if c.leaf.hash != h || c.leaf.key != key {
			return n, nil, false
		}
		return n.shrunk(pos, bit, depth)
	}

	sub, pulled, gone := dissoc(c.sub, h, key, depth+1)
	switch {
	case !gone:
		return n, nil, false
	case pulled != nil:
		next := n.withReplaced(pos, child{leaf: pulled})
		if depth > 0 && len(next.children) == 1 {
			// The subtrie collapsed into a leaf and this node now holds only
			// that leaf, so it collapses in turn.
			return nil, pulled, true
		}
		return next, nil, true
	case sub == nil:
		return n.shrunk(pos, bit, depth)
	default:
		return n.withReplaced(pos, child{sub: sub}), nil, true
	}
}

// shrunk returns what a node becomes when the slot at pos is dropped: nothing,
// a single leaf for the parent to adopt, or a smaller node.
func (n *node) shrunk(pos int, bit uint32, depth uint) (replacement *node, pull *leaf, removed bool) {
	switch {
	case len(n.children) == 1:
		return nil, nil, true
	case len(n.children) == 2 && depth > 0 && n.children[1-pos].leaf != nil:
		return nil, n.children[1-pos].leaf, true
	default:
		return n.withRemoved(pos, bit), nil, true
	}
}

// walk visits every leaf in the tree, stopping when fn returns false and
// reporting whether it ran to the end.
func walk(n *node, fn func(*leaf) bool) bool {
	for i := range n.children {
		c := &n.children[i]
		if c.leaf != nil {
			if !fn(c.leaf) {
				return false
			}
			continue
		}
		if !walk(c.sub, fn) {
			return false
		}
	}
	return true
}

// change says what an operation did to the tree.
//
// It is the difference between a publication that moved a key in or out, and so
// changed the trie's shape, and one that swapped a record for another under the
// same key. Both copy a path; only the first changes what the path is.
//
// The values ascend by how much of the tree the publication changed, which is
// what lets a batch classify itself with a maximum over its keys: a batch that
// moved one key is structural however many of its other keys only replaced a
// record.
type change uint8

const (
	// changeNone means the tree is the one it was, so nothing is published.
	changeNone change = iota
	// changeMeta means the tree holds the same entries with the same records,
	// and only the bookkeeping that travels with the root has moved. The
	// sweeper's expiry hint is the one thing here that can move on its own.
	changeMeta
	// changePayload means one entry's record was replaced.
	changePayload
	// changeShape means a key was added or removed.
	changeShape
)

// publish stores a new generation and counts it in the class it belongs to.
//
// The classes are counted apart because this design's argument is that its
// write classes cost different amounts, and a column that mixed a record
// replacement with a sweeper's republished hint would report sweeps as writes.
func (t *Table) publish(g *generation, c change) {
	t.published.Store(g)
	t.publications.Add(1)
	switch c {
	case changeShape:
		t.structural.Add(1)
	case changePayload:
		t.payload.Add(1)
	default:
		t.meta.Add(1)
	}
}

// applyLocked applies fn to one key against g and returns the generation that
// results, without publishing it.
//
// Not publishing is what makes an atomic batch trivial here: the caller can
// thread a private tree through as many keys as it likes and, if one of them is
// refused, drop it. Nothing was ever visible, so nothing has to be undone.
//
// It must be called with mu held, because fn has to decide from the state it is
// then applied to.
func (t *Table) applyLocked(g generation, h uint64, key string, now int64, fn engine.UpdateFunc) (generation, engine.Result, change, error) {
	prev := lookup(g.root, h, key)

	var cur engine.Record
	// present is what is physically in the slot and found is what an operation
	// can see, and they differ on exactly one entry: one whose deadline has
	// passed and which no sweep has reached.
	present := prev != nil
	found := false
	if present && !prev.rec.Expired(now) {
		// An expired entry is absent to every operation from the moment it
		// expires, whatever the sweeper has yet to do about it.
		cur, found = prev.rec, true
	}

	next, action, err := fn(cur, found, present)
	if err != nil {
		return g, engine.Result{}, changeNone, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	switch action {
	case engine.ActionNone:
		return g, res, changeNone, nil

	case engine.ActionSet:
		t.rev++
		next.Ver = t.rev
		root, added := assoc(g.root, 0, &leaf{hash: h, key: key, rec: next})
		g.root = root
		made := changePayload
		switch {
		case added:
			made = changeShape
			g.count++
			g.keyBytes += int64(len(key))
			g.valBytes += int64(len(next.Val))
		default:
			// The key is already there, expired or not, so only the value's
			// size changes. Counting the key again because the old entry had
			// expired would inflate the total for as long as the sweeper took.
			g.valBytes += int64(len(next.Val)) - int64(len(prev.rec.Val))
		}
		if next.Exp != 0 && (g.minExp == 0 || next.Exp < g.minExp) {
			// Widen the expiry hint. It is only a hint: after a deletion it may
			// be earlier than the true minimum, which costs a wasted sweep and
			// never a missed one.
			g.minExp = next.Exp
		}
		res.Next = next
		return g, res, made, nil

	case engine.ActionDelete:
		if prev == nil {
			return g, res, changeNone, nil
		}
		root, _, removed := dissoc(g.root, h, key, 0)
		if !removed {
			return g, res, changeNone, nil
		}
		if root == nil {
			root = &node{}
		}
		g.root = root
		g.count--
		g.keyBytes -= int64(len(key))
		g.valBytes -= int64(len(prev.rec.Val))
		return g, res, changeShape, nil
	}
	return g, res, changeNone, nil
}

// Update applies fn to a key.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	g, res, made, err := t.applyLocked(*t.published.Load(), h, key, now, fn)
	if err != nil {
		return engine.Result{}, err
	}
	if made != changeNone {
		t.publish(&g, made)
	}
	// Published before the writer's lock is released, so that this change and
	// every other change to this key reach a subscriber in the order they were
	// applied; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// UpdateMany applies fn to several keys.
//
// An atomic batch is one publication of a tree built privately, so there is no
// lock ordering to get right and no partially applied batch to unwind: a batch
// that fails is a tree that is dropped.
func (t *Table) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	results := make([]engine.Result, len(keys))

	if !atomicBatch {
		for i, k := range keys {
			r, err := t.Update(hs[i], k, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
				return fn(i, cur, found, present)
			})
			if err != nil {
				return results, err
			}
			results[i] = r
		}
		return results, nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	g := *t.published.Load()
	batch := changeNone
	for i, k := range keys {
		next, res, made, err := t.applyLocked(g, hs[i], k, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
			return fn(i, cur, found, present)
		})
		if err != nil {
			return results, err
		}
		// A later key in the batch sees what an earlier one did, because it is
		// applied to the tree the earlier one produced.
		g, results[i] = next, res
		batch = max(batch, made)
	}
	if batch != changeNone {
		t.publish(&g, batch)
	}

	// After the tree is published and before the lock is released. A key
	// changed by a batch is a key changed, so a subscriber has to see it in the
	// same order as a single write of that key; see [engine.ChangeHook].
	for i, k := range keys {
		t.publishChangeLocked(k, results[i])
	}
	return results, nil
}

// Range visits every live entry.
//
// It walks one immutable tree, so it observes a single instant however long it
// takes and whatever is written meanwhile, and it holds no lock, so a callback
// that writes to the store cannot deadlock against it.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	walk(t.published.Load().root, func(l *leaf) bool {
		if l.rec.Expired(now) {
			return true
		}
		return fn(l.key, l.rec)
	})
}

// Len returns the number of entries.
func (t *Table) Len() int64 { return t.published.Load().count }

// Bytes returns the bytes of keys and of values held, counted apart.
//
// Both come from the one published generation, so they describe the same
// instant of the same tree, which is what makes them safe to subtract from one
// another or to add together.
func (t *Table) Bytes() (keys, values int64) {
	g := t.published.Load()
	return g.keyBytes, g.valBytes
}

// Clear removes every entry.
//
// Revisions carry on from where they were, because a key written after a clear
// is a later version of that key than one written before it, and a reader
// comparing revisions across the clear must not be told otherwise.
func (t *Table) Clear() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.publish(&generation{root: &node{}}, changeShape)
}

// Shards returns the number of partitions, which is one.
//
// A persistent trie has nothing to partition: readers take no lock, so there is
// no lock to split, and the sweeper walks the one tree.
//
// That has a consequence for expiry which is not obvious and which the bake-off
// will otherwise read as a leak. The front end spends its sweep budget per
// shard, so at the default of a hundred and twenty-eight entries a second this
// table reclaims a hundred and twenty-eight, where a sixty-four-shard table
// reclaims eight thousand. On a store whose entries leave by expiry rather than
// by deletion, any arrival rate above that makes this design grow without
// bound while a sharded one keeps up. Raise Expiration.SweepBudget for a store
// with a high expiry rate, or accept that this candidate is for stores whose
// keys are overwritten rather than expired.
func (t *Table) Shards() int { return 1 }

// Fence waits for the write already inside this table to finish publishing.
//
// One pass over the one lock, which is what this table's section is: a write
// takes it before it calls the caller's function and has published the new
// root before it lets it go, so a lock taken once since the caller barred new
// writes leaves nothing a walk would miss. Nothing is held when this returns;
// see [engine.Engine.Fence].
func (t *Table) Fence() { engine.Fence(&t.mu) }

// SweepShard reclaims expired entries.
func (t *Table) SweepShard(shard int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	if shard != 0 {
		// There is one partition, so any other index names nothing.
		return 0, 0
	}

	// The cheap path: nothing expires, or nothing has expired yet, so there is
	// no need to lock or to walk. This is what makes a store of permanent
	// entries pay nothing for the sweeper.
	if minExp := t.published.Load().minExp; minExp == 0 || minExp > now {
		return 0, minExp
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	g := *t.published.Load()
	var (
		expired []*leaf
		next    int64
	)
	walk(g.root, func(l *leaf) bool {
		if l.rec.Exp == 0 {
			return true
		}
		if l.rec.Expired(now) && len(expired) < budget {
			expired = append(expired, l)
			return true
		}
		// Everything not reclaimed on this pass, expired or not, sets the hint
		// that brings the sweeper back.
		if next == 0 || l.rec.Exp < next {
			next = l.rec.Exp
		}
		return true
	})

	reclaimed := 0
	for _, l := range expired {
		root, _, removed := dissoc(g.root, l.hash, l.key, 0)
		if !removed {
			continue
		}
		if root == nil {
			root = &node{}
		}
		g.root = root
		g.count--
		g.keyBytes -= int64(len(l.key))
		g.valBytes -= int64(len(l.rec.Val))
		reclaimed++
		if onExpire != nil {
			onExpire(l.key, l.rec)
		}
	}

	if reclaimed == 0 && next == g.minExp {
		// Nothing was reclaimed and the hint is the one already published, so
		// there is no new tree to publish. Publishing an identical one would
		// cost the sweeper a publication per pass and make the counter that
		// exists to expose write cost report sweeps instead.
		return 0, next
	}
	g.minExp = next
	// Reclaiming entries changes which keys exist. Republishing only because
	// the hint moved changes no entry at all, which happens whenever the entry
	// that set the hint was deleted rather than expired, so the hint the
	// deletion left behind is earlier than the true minimum. That is an
	// ordinary sequence and it must not land in a write column.
	made := changeMeta
	if reclaimed > 0 {
		made = changeShape
	}
	t.publish(&g, made)
	return reclaimed, next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// There is one partition, so the index names it and nothing else. One
// publication for the batch rather than one per key, because a publication is
// what the counter that exposes this table's write cost counts.
//
// The earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(_ int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	g := *t.published.Load()
	reclaimed := 0
	for _, k := range keys {
		h := t.hasher.String(k)
		l := lookup(g.root, h, k)
		if l == nil || !l.rec.Expired(now) {
			continue
		}
		root, _, removed := dissoc(g.root, h, k, 0)
		if !removed {
			continue
		}
		if root == nil {
			root = &node{}
		}
		g.root = root
		g.count--
		g.keyBytes -= int64(len(k))
		g.valBytes -= int64(len(l.rec.Val))
		reclaimed++
		if onExpire != nil {
			onExpire(k, l.rec)
		}
	}
	if reclaimed == 0 {
		// Nothing went, so the tree is the one already published and
		// republishing it would put a sweep in a column that exists to report
		// what writes cost.
		return 0
	}
	t.publish(&g, changeShape)
	return reclaimed
}

// SetChangeHook installs the front end's publication hook.
func (t *Table) SetChangeHook(fn engine.ChangeHook) { t.onChange = fn }

// publishChangeLocked hands the front end a change this table has just applied,
// while the section that applied it is still held.
//
// An update that decided nothing changed nothing, so it is not a change and is
// not published: a subscriber told about a compare-and-swap that did not swap
// would record a write that never happened.
func (t *Table) publishChangeLocked(key string, res engine.Result) {
	if t.onChange != nil && res.Action != engine.ActionNone {
		t.onChange(key, res)
	}
}

// Traits describes this table.
func (t *Table) Traits() engine.Traits {
	return engine.Traits{
		Name: "persistent hash array mapped trie",
		// Keys come out in hash order, which is no order at all to a caller.
		Ordered: false,
		// A snapshot is the published root, which is already immutable. This is
		// the design's other advantage and it costs one atomic load.
		Snapshot: true,
		// Range walks one tree that cannot change, so it sees one instant.
		RangeIsConsistent: true,
		// One publication point for the whole table, so a batch becomes
		// visible in a single atomic store and a reader sees all of it or
		// none.
		BatchIsolated: true,
		// Each entry accounts for two pointer fields in the leaf and two in its
		// parent slot. Each interior node adds three more for its slice and
		// parent slot. With roughly 0.3 interior nodes per entry in a sparse
		// 32-way trie, the estimate is 4 + 3 × 0.3 traceable words per entry.
		GCPointersPerEntry: 4.9,
		// The tree grows a node at a time and has no capacity to run out of.
		MaxEntries: 0,
	}
}

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	dst.Publications = t.publications.Load()
	// The distinction is this design's claim, made checkable. A structural
	// publication changed which keys exist and so changed the shape of the
	// tree; a payload publication replaced one entry's record and copied only
	// the path to it. In the copy-on-write table every publication is
	// structural because every write rebuilds a whole shard, so comparing the
	// two columns compares the two designs.
	dst.StructuralPublications = t.structural.Load()
	dst.PayloadPublications = t.payload.Load()
	// A sweep that reclaims nothing but has to republish the expiry hint stored
	// a root without replacing any record, so it is counted here rather than as
	// a payload write. It is the only publication this table makes that carries
	// no new record, and counting it as one would let a store that is only
	// being swept report a write rate.
	dst.MetadataPublications = t.meta.Load()
	dst.GCPointersPerEntry = t.Traits().GCPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

// Snapshot returns a point-in-time view.
//
// It is one atomic load. The tree it names is immutable, so the view needs no
// copying, no locking and no coordination with writers; what it costs is
// retention, because holding it keeps every node it reaches alive however much
// of the tree has since been replaced.
func (t *Table) Snapshot() engine.Snapshot {
	return &snapshot{gen: t.published.Load()}
}

// snapshot is a published generation held open.
type snapshot struct {
	gen *generation
}

// Get returns the record for a key as of the snapshot.
func (s *snapshot) Get(h uint64, key string, now int64) (engine.Record, bool) {
	if s.gen == nil {
		return engine.Record{}, false
	}
	l := lookup(s.gen.root, h, key)
	if l == nil || l.rec.Expired(now) {
		return engine.Record{}, false
	}
	return l.rec, true
}

// Range visits every live entry as of the snapshot.
func (s *snapshot) Range(now int64, fn func(string, engine.Record) bool) {
	if s.gen == nil {
		return
	}
	walk(s.gen.root, func(l *leaf) bool {
		if l.rec.Expired(now) {
			return true
		}
		return fn(l.key, l.rec)
	})
}

// Len returns the number of entries in the snapshot.
func (s *snapshot) Len() int64 {
	if s.gen == nil {
		return 0
	}
	return s.gen.count
}

// Release drops the view, so that the nodes it held can be collected.
func (s *snapshot) Release() { s.gen = nil }

var (
	_ engine.Engine      = (*Table)(nil)
	_ engine.Snapshotter = (*Table)(nil)
)
