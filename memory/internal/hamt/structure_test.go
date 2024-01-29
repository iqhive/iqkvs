package hamt

import (
	"math/bits"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// fixedHasher sends every key to one hash, so that every pair of keys collides
// on all 64 bits.
//
// Full collisions are the case a real store will never see and a wrong
// implementation will silently lose keys on, so the only way to know the
// collision node works is to make collisions certain.
type fixedHasher uint64

func (h fixedHasher) String(string) uint64 { return uint64(h) }
func (h fixedHasher) Bytes([]byte) uint64  { return uint64(h) }

// narrowHasher keeps only the low bits of an ordinary hash.
//
// It makes the trie behave as if it held vastly more keys than it does: the
// paths run to the bottom, single-child chains appear, and collision nodes fill
// up. A structure that is only ever tested with well-spread hashes is only
// tested at the top two levels.
type narrowHasher struct{ keep uint }

func (h narrowHasher) String(s string) uint64 { return h.Bytes([]byte(s)) }

func (h narrowHasher) Bytes(b []byte) uint64 {
	// FNV-1a, written out so that the test is reproducible from run to run and
	// does not depend on a seeded hasher.
	sum := uint64(14695981039346656037)
	for _, c := range b {
		sum ^= uint64(c)
		sum *= 1099511628211
	}
	if h.keep >= 64 {
		return sum
	}
	return sum & (1<<h.keep - 1)
}

// treeCheck walks a published tree and holds it to every structural invariant
// the design depends on.
type treeCheck struct {
	t      *testing.T
	nodes  map[*node]bool
	leaves map[*leaf]bool
	found  map[string]engine.Record
}

// checkTree verifies the tree's shape and returns the entries it reached.
//
// The invariants are the ones a persistent trie can quietly break: a node
// reachable twice means a write aliased a node it should have copied, so a
// later write would be seen through a generation that was supposed to be
// immutable; an empty or single-leaf node left behind by a deletion means
// lookups walk levels that hold nothing, and the structure degrades with churn
// rather than staying the shape an insert would have built.
func checkTree(t *testing.T, tbl *Table) map[string]engine.Record {
	t.Helper()
	c := &treeCheck{
		t:      t,
		nodes:  map[*node]bool{},
		leaves: map[*leaf]bool{},
		found:  map[string]engine.Record{},
	}
	c.node(tbl.published.Load().root, 0, 0)
	return c.found
}

func (c *treeCheck) node(n *node, depth uint, prefix uint64) {
	c.t.Helper()
	if n == nil {
		c.t.Fatalf("a nil node at depth %d: a slot holds neither a subtrie nor an entry", depth)
	}
	if c.nodes[n] {
		c.t.Fatalf("the node at depth %d is reachable twice: a write aliased a node it "+
			"should have copied, so one generation can see another change", depth)
	}
	c.nodes[n] = true

	if depth > maxIndexDepth {
		c.collisionNode(n, depth, prefix)
		return
	}

	if n.bitmap != 0 && bits.OnesCount32(n.bitmap) != len(n.children) {
		c.t.Fatalf("depth %d: the bitmap has %d bits set but the node holds %d children, "+
			"so popcount indexing reads the wrong slot",
			depth, bits.OnesCount32(n.bitmap), len(n.children))
	}
	switch {
	case len(n.children) == 0 && depth > 0:
		c.t.Fatalf("depth %d: an empty node survived a deletion", depth)
	case len(n.children) == 1 && depth > 0 && n.children[0].leaf != nil:
		c.t.Fatalf("depth %d: a node holds one leaf and nothing else, so every lookup for "+
			"it walks a level that decides nothing", depth)
	}

	pos := 0

	count := uint32(fanout)
	for idx := uint32(0); idx < count; idx++ {

		if n.bitmap&(1<<idx) == 0 {
			continue
		}
		ch := n.children[pos]
		pos++

		below := prefix | uint64(idx)<<(depth*stride)
		switch {
		case ch.sub != nil && ch.leaf != nil:
			c.t.Fatalf("depth %d branch %d: a slot holds both a subtrie and an entry", depth, idx)
		case ch.leaf != nil:
			c.leaf(ch.leaf, depth+1, below)
		case ch.sub != nil:
			c.node(ch.sub, depth+1, below)
		default:
			c.t.Fatalf("depth %d branch %d: an occupied slot holds nothing", depth, idx)
		}

	}

}

func (c *treeCheck) collisionNode(n *node, depth uint, prefix uint64) {
	c.t.Helper()
	if n.bitmap != 0 {
		c.t.Fatalf("a collision node carries a bitmap of %#x; it has no bits left to index with", n.bitmap)
	}
	if len(n.children) < 2 {
		c.t.Fatalf("a collision node holds %d entries; fewer than two is a node that should "+
			"have collapsed into its parent", len(n.children))
	}
	for i := range n.children {
		if n.children[i].leaf == nil {
			c.t.Fatal("a collision node holds a subtrie, but there are no hash bits left to branch on")
		}
		if got, want := n.children[i].leaf.hash, n.children[0].leaf.hash; got != want {
			c.t.Fatalf("a collision node holds hashes %#x and %#x, which are not a collision", got, want)
		}
		c.leaf(n.children[i].leaf, depth, prefix)
	}
}

func (c *treeCheck) leaf(l *leaf, depth uint, prefix uint64) {
	c.t.Helper()
	if l == nil {
		c.t.Fatal("a nil leaf in an occupied slot")
	}
	if c.leaves[l] {
		c.t.Fatalf("the leaf for %q is reachable twice", l.key)
	}
	c.leaves[l] = true

	// The path to a leaf must spell out the low bits of its hash, or a lookup
	// for that key descends somewhere else and never finds it.
	used := depth * stride
	m := ^uint64(0)
	if used < 64 {
		m = 1<<used - 1
	}
	if l.hash&m != prefix&m {
		c.t.Fatalf("the leaf for %q has hash %#x but sits under the path %#x at depth %d",
			l.key, l.hash, prefix, depth)
	}

	if _, dup := c.found[l.key]; dup {
		c.t.Fatalf("the key %q is stored twice", l.key)
	}
	c.found[l.key] = l.rec
}

// countNodes collects every node reachable from a root.
func countNodes(n *node, into map[*node]bool) {
	into[n] = true
	for i := range n.children {
		if sub := n.children[i].sub; sub != nil {
			countNodes(sub, into)
		}
	}
}

func setKey(t *testing.T, tbl *Table, key, value string) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// setExpiringKey writes a key that expires at exp, where zero is permanent.
func setExpiringKey(t *testing.T, tbl *Table, key, value string, exp int64) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func deleteKey(t *testing.T, tbl *Table, key string) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

// The reason this structure exists is that a write copies a path rather than a
// table. If that stopped being true, every measurement in the bake-off would
// still pass and the design would have become an expensive copy-on-write map,
// so the claim is asserted rather than described.
func TestAWriteCopiesOnlyThePathToTheLeaf(t *testing.T) {
	tbl := New(Config{})

	count2 := 20000
	for i := 0; i < count2; i++ {

		setKey(t, tbl, "key"+strconv.Itoa(i), "v")

	}

	before := map[*node]bool{}
	countNodes(tbl.published.Load().root, before)

	setKey(t, tbl, "one more", "v")

	after := map[*node]bool{}
	countNodes(tbl.published.Load().root, after)

	fresh := 0
	for n := range after {
		if !before[n] {
			fresh++
		}
	}
	// A path is at most one node per level, plus the node a split creates.
	if fresh > maxIndexDepth+2 {
		t.Errorf("one write allocated %d new nodes; a path copy is at most %d",
			fresh, maxIndexDepth+2)
	}
	shared := len(after) - fresh
	if shared*20 < len(before)*19 {
		t.Errorf("one write shared only %d of %d nodes; the tree is being rebuilt, not shared",
			shared, len(before))
	}
	t.Logf("a write into a tree of %d nodes allocated %d and shared %d", len(before), fresh, shared)
}

// Deleting everything must leave the shape an empty tree would have had, not a
// skeleton of the tree that was there. A structure that keeps its interior
// nodes after their entries are gone grows without bound under a fill-and-drain
// workload, which is the failure this checks for.
func TestDeletionLeavesNoEmptyOrUndersizedNodes(t *testing.T) {
	for _, h := range []struct {
		name   string
		hasher interface{ String(string) uint64 }
	}{
		{"spread", nil},
		{"narrow", narrowHasher{keep: 8}},
	} {
		h := h
		{
			t.Run(h.name, func(t *testing.T) {
				cfg := Config{}
				if h.hasher != nil {
					cfg.Hasher = narrowHasher{keep: 8}
				}
				tbl := New(cfg)

				const n = 2000

				count3 := n
				for i := 0; i < count3; i++ {

					setKey(t, tbl, "key"+strconv.Itoa(i), "v")

				}

				checkTree(t, tbl)

				count4 := n
				for i := 0; i < count4; i++ {

					if i%3 == 0 {
						continue
					}
					deleteKey(t, tbl, "key"+strconv.Itoa(i))

				}

				left := checkTree(t, tbl)

				count5 := n
				for i := 0; i < count5; i++ {

					key := "key" + strconv.Itoa(i)
					_, ok := left[key]
					if want := i%3 == 0; ok != want {
						t.Fatalf("%q reachable=%v, want %v", key, ok, want)
					}

				}

				count6 := n
				for i := 0; i < count6; i++ {

					if i%3 == 0 {
						deleteKey(t, tbl, "key"+strconv.Itoa(i))
					}

				}

				if got := checkTree(t, tbl); len(got) != 0 {
					t.Fatalf("%d entries survived deleting everything", len(got))
				}
				nodes := map[*node]bool{}
				countNodes(tbl.published.Load().root, nodes)
				if len(nodes) != 1 {
					t.Errorf("an emptied tree kept %d nodes; only the root should remain", len(nodes))
				}
				if tbl.Len() != 0 || tbl.Bytes() != 0 {
					t.Errorf("an emptied tree reports Len=%d Bytes=%d", tbl.Len(), tbl.Bytes())
				}
			})
		}
	}
}

// Two keys with the same 64-bit hash must both be stored and both be findable.
// Losing one would be silent: the store would answer with the other key's
// value, and no test that uses a real hasher would ever produce the case.
func TestFullHashCollisionsKeepEveryKey(t *testing.T) {
	tbl := New(Config{Hasher: fixedHasher(0x0123456789abcdef)})

	keys := []string{"alpha", "bravo", "charlie", "delta", "echo"}
	for _, k := range keys {
		setKey(t, tbl, k, "value-"+k)
	}
	found := checkTree(t, tbl)
	if len(found) != len(keys) {
		t.Fatalf("%d of %d colliding keys are reachable", len(found), len(keys))
	}
	for _, k := range keys {
		r, ok := tbl.Get(tbl.Hash(k), k, 0)
		if !ok || r.Val != "value-"+k {
			t.Errorf("%q: %q found=%v", k, r.Val, ok)
		}
	}
	if _, ok := tbl.Get(tbl.Hash("absent"), "absent", 0); ok {
		t.Error("a key that was never written was found among the collisions")
	}

	// Removing all but one must collapse the collision node too: the survivor
	// belongs in its parent as a leaf, not alone in a node built for a case
	// that no longer applies.
	for _, k := range keys[:len(keys)-1] {
		deleteKey(t, tbl, k)
	}
	left := checkTree(t, tbl)
	if len(left) != 1 {
		t.Fatalf("%d entries left, want 1", len(left))
	}
	survivor := keys[len(keys)-1]
	if r, ok := tbl.Get(tbl.Hash(survivor), survivor, 0); !ok || r.Val != "value-"+survivor {
		t.Errorf("the surviving key reads %q found=%v", r.Val, ok)
	}
	nodes := map[*node]bool{}
	countNodes(tbl.published.Load().root, nodes)
	if len(nodes) != 1 {
		t.Errorf("the collapsed collision left %d nodes; the survivor belongs in the root", len(nodes))
	}
}

// FuzzTrieStructure drives arbitrary sequences of writes and deletions and then
// holds the tree to both halves of the contract: it must agree with a plain map
// about what it holds, and it must be a well-formed trie while it does.
//
// The two halves catch different faults. Agreeing with the map catches a lost
// or resurrected key; the structural walk catches a tree that answers correctly
// today and has aliased a shared node or kept a dead level that will cost it
// later.
func FuzzTrieStructure(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5}, uint8(64))
	f.Add([]byte{1, 129, 1, 129, 2, 130}, uint8(4))
	f.Add([]byte{7, 7, 7, 135, 7, 135, 135}, uint8(8))
	f.Add(make([]byte, 300), uint8(3))

	f.Fuzz(func(t *testing.T, ops []byte, keep uint8) {
		if len(ops) > 4096 {
			ops = ops[:4096]
		}
		// A hash with very few bits forces the deep paths and the collision
		// nodes that a well-spread hash would never reach.
		tbl := New(Config{Hasher: narrowHasher{keep: uint(keep)%64 + 1}})
		model := map[string]string{}

		for i, op := range ops {
			key := "k" + strconv.Itoa(int(op&0x3f))
			if op&0x80 != 0 {
				deleteKey(t, tbl, key)
				delete(model, key)
				continue
			}
			value := "v" + strconv.Itoa(i)
			setKey(t, tbl, key, value)
			model[key] = value
		}

		found := checkTree(t, tbl)
		if len(found) != len(model) {
			t.Fatalf("the tree holds %d entries and the model %d", len(found), len(model))
		}
		for k, want := range model {
			// Reachable by walking the structure.
			if got, ok := found[k]; !ok || got.Val != want {
				t.Fatalf("walking the tree found %q=%q ok=%v, want %q", k, got.Val, ok, want)
			}
			// And reachable by the lookup path, which is a different walk.
			if got, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || got.Val != want {
				t.Fatalf("looking up %q gave %q ok=%v, want %q", k, got.Val, ok, want)
			}
		}
		if got := tbl.Len(); got != int64(len(model)) {
			t.Fatalf("Len is %d, want %d", got, len(model))
		}
		var bytes int64
		for k, v := range model {
			bytes += int64(len(k) + len(v))
		}
		if got := tbl.Bytes(); got != bytes {
			t.Fatalf("Bytes is %d, want %d", got, bytes)
		}
	})
}

// Sweeping removes entries one at a time from a tree it has already walked, so
// it is a second, quite different caller of the deletion path: it deletes from
// a tree that its own earlier deletions have already reshaped. A sweeper that
// left the structure damaged would be found only by a later lookup, and only
// on a store that had been running long enough to expire something.
func TestSweepingLeavesAWellFormedTree(t *testing.T) {
	tbl := New(Config{Hasher: narrowHasher{keep: 9}})

	const n = 600
	permanent := map[string]bool{}

	count7 := n
	for i := 0; i < count7; i++ {

		key := "key" + strconv.Itoa(i)
		exp := int64(0)
		if i%2 == 0 {
			exp = 1000
		} else {
			permanent[key] = true
		}
		_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v", Exp: exp}, engine.ActionSet, nil
		})
		if err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}

	}

	// A budget of seven so that the sweep takes many passes, which is how the
	// front end actually drives it: a little at a time, never a stall.
	reclaimed := 0

	for remaining := n; remaining > 0; remaining-- {

		got, next := tbl.SweepShard(0, 2000, 7, nil)
		reclaimed += got
		if got == 0 && next == 0 {
			break
		}

	}

	if reclaimed != n/2 {
		t.Fatalf("the sweep reclaimed %d entries, want %d", reclaimed, n/2)
	}

	left := checkTree(t, tbl)
	if len(left) != len(permanent) {
		t.Fatalf("%d entries survived the sweep, want %d", len(left), len(permanent))
	}
	for key := range permanent {
		if _, ok := left[key]; !ok {
			t.Fatalf("the sweep removed %q, which never expires", key)
		}
		if _, ok := tbl.Get(tbl.Hash(key), key, 3000); !ok {
			t.Fatalf("%q is in the tree but the lookup path cannot reach it", key)
		}
	}
	if got, want := tbl.Len(), int64(len(permanent)); got != want {
		t.Errorf("Len is %d after the sweep, want %d", got, want)
	}
}

// The pointer estimate depends on how densely the interior nodes are filled.
// Counting nodes at several tree sizes checks the estimate against the layout.
func TestPointerCountMatchesTheTreeItDescribes(t *testing.T) {
	for _, n := range []int{1_000, 10_000, 100_000} {
		tbl := New(Config{})

		count8 := n
		for i := 0; i < count8; i++ {

			setKey(t, tbl, "key"+strconv.Itoa(i), "v")

		}

		nodes := map[*node]bool{}
		countNodes(tbl.published.Load().root, nodes)

		// Four pointer-shaped words an entry for the leaf and its parent slot,
		// plus three for each interior node: its slice header and its own slot
		// in its parent.
		want := 4 + 3*float64(len(nodes))/float64(n)
		got := tbl.Traits().GCPointersPerEntry

		if diff := got - want; diff > 0.5 || diff < -0.5 {
			t.Errorf("at %d entries the tree holds %d interior nodes, which costs %.2f "+
				"pointers an entry; Traits reports %.2f", n, len(nodes), want, got)
		}
	}
}

// An entry that has expired but that the sweeper has not reached yet is absent
// to every read, and it must still be deletable. The delete path looks the key
// up and proceeds on whether the leaf is there rather than on whether its
// record has expired, which is deliberate: guarding it with the same expiry
// check the read path uses would turn such a delete into a no-op, after which
// Len goes on counting an entry no caller can see and no Delete can remove
// until the sweeper reaches it. On a table that sweeps one partition at the
// front end's budget, that is a wait measured in seconds per hundred entries.
func TestDeletingAnExpiredEntryStillRemovesIt(t *testing.T) {
	tbl := New(Config{})
	setExpiringKey(t, tbl, "gone", "value", 1000)
	setExpiringKey(t, tbl, "stays", "v", 0)

	const now = 2000
	if _, ok := tbl.Get(tbl.Hash("gone"), "gone", now); ok {
		t.Fatal("the entry has not expired, so this test is not exercising the case it names")
	}

	saw := false
	_, err := tbl.Update(tbl.Hash("gone"), "gone", now, func(_ engine.Record, found bool) (engine.Record, engine.Action, error) {
		saw = found
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting an expired entry: %v", err)
	}
	if saw {
		t.Error("the update function was told an expired entry is present")
	}

	left := checkTree(t, tbl)
	if _, ok := left["gone"]; ok {
		t.Error("the expired entry is still in the tree after being deleted, so nothing but " +
			"the sweeper can remove it")
	}
	if got, want := tbl.Len(), int64(1); got != want {
		t.Errorf("Len is %d after deleting an expired entry, want %d: the entry is still "+
			"being counted", got, want)
	}
	if got, want := tbl.Bytes(), int64(len("stays")+len("v")); got != want {
		t.Errorf("Bytes is %d, want %d: the deleted entry's key and value are still counted", got, want)
	}
	if reclaimed, _ := tbl.SweepShard(0, now, 128, nil); reclaimed != 0 {
		t.Errorf("the sweeper reclaimed %d entries that a delete had already removed", reclaimed)
	}
}

// A sweep that reclaims nothing and computes the hint that is already published
// has no new tree to publish, and must publish none. The tree it would store is
// the one already stored, so publishing it costs an allocation and a
// publication on every pass and makes the counter that exists to expose write
// cost report the sweeper instead. A zero budget is the sweep that reaches this
// case: the hint says entries are due, and the pass is allowed to remove none
// of them.
func TestASweepThatReclaimsNothingPublishesNothing(t *testing.T) {
	tbl := New(Config{})

	count9 := 20
	for i := 0; i < count9; i++ {

		setExpiringKey(t, tbl, "key"+strconv.Itoa(i), "v", 1000)

	}

	before := tbl.published.Load()
	publications := tbl.publications.Load()

	for remaining2 := 10; remaining2 > 0; remaining2-- {

		reclaimed, next := tbl.SweepShard(0, 2000, 0, nil)
		if reclaimed != 0 {
			t.Fatalf("a sweep with no budget reclaimed %d entries", reclaimed)
		}
		if next != 1000 {
			t.Fatalf("the sweep reports the next expiry as %d, want 1000", next)
		}

	}

	if got := tbl.published.Load(); got != before {
		t.Error("a sweep that reclaimed nothing published a new root for a tree identical " +
			"to the one already published")
	}
	if got := tbl.publications.Load(); got != publications {
		t.Errorf("ten sweeps that reclaimed nothing published %d roots, want none: the "+
			"publication counters would report the sweeper rather than the writers",
			got-publications)
	}
	if got, want := tbl.Len(), int64(20); got != want {
		t.Errorf("Len is %d after sweeps that reclaimed nothing, want %d", got, want)
	}
}
