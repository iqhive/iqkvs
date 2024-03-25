package hamt

import (
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// The trie's cost is its layout: every entry carries a leaf, a slot in its
// parent and a share of the interior nodes, and the reported garbage-collector
// pointer count is arithmetic over exactly these sizes. If a field is added or
// reordered, that number becomes a fiction and the bake-off's memory column is
// wrong without anything failing, which is why these are pinned rather than
// left to be inferred.
func TestNodeLayout(t *testing.T) {
	if got, want := unsafe.Sizeof(child{}), uintptr(16); got != want {
		t.Errorf("a slot is %d bytes, want %d: a slot is two pointers and nothing else, "+
			"and the path copy on every write moves one of these per child", got, want)
	}
	if got, want := unsafe.Offsetof(child{}.sub), uintptr(0); got != want {
		t.Errorf("child.sub is at offset %d, want %d", got, want)
	}
	if got, want := unsafe.Offsetof(child{}.leaf), uintptr(8); got != want {
		t.Errorf("child.leaf is at offset %d, want %d", got, want)
	}

	if got, want := unsafe.Sizeof(node{}), uintptr(32); got != want {
		t.Errorf("a node is %d bytes, want %d: a bitmap and a slice header, so a node "+
			"copied on the write path costs 32 bytes plus its slots", got, want)
	}
	if got, want := unsafe.Offsetof(node{}.bitmap), uintptr(0); got != want {
		t.Errorf("node.bitmap is at offset %d, want %d: the read path loads it first", got, want)
	}
	if got, want := unsafe.Offsetof(node{}.children), uintptr(8); got != want {
		t.Errorf("node.children is at offset %d, want %d", got, want)
	}

	if got, want := unsafe.Sizeof(leaf{}), uintptr(8+16+unsafe.Sizeof(engine.Record{})); got != want {
		t.Errorf("a leaf is %d bytes, want %d", got, want)
	}
	// A lookup that reaches a leaf reads its hash, its key and its record. One
	// line means that costs one miss rather than two.
	if unsafe.Sizeof(leaf{}) > cacheLine {
		t.Errorf("a leaf is %d bytes and no longer fits in one %d-byte cache line",
			unsafe.Sizeof(leaf{}), cacheLine)
	}

	// One generation is allocated per write, so its size is part of the write
	// cost this design exists to keep small. It holds five words rather than
	// four because the byte total is reported as two numbers, bytes of keys and
	// bytes of values; see [engine.Engine.Bytes]. The alternative was to keep
	// the two outside the generation, and then a caller asking a tree how much
	// it holds could be answered from a different instant than the tree it had
	// just read, which is what travelling with the root exists to prevent.
	if got, want := unsafe.Sizeof(generation{}), uintptr(40); got != want {
		t.Errorf("a generation is %d bytes, want %d", got, want)
	}
}

// The root pointer is loaded by every reader and the writer's fields are
// written by every writer. Sharing a cache line between them would have every
// write invalidate the readers' line, which would cost the lock-free read path
// exactly what not locking saved it.
func TestTableSeparatesReadersFromWriters(t *testing.T) {
	if got := unsafe.Offsetof(Table{}.published); got != 0 {
		t.Errorf("the published root is at offset %d, want 0", got)
	}
	if got := unsafe.Offsetof(Table{}.mu); got != cacheLine {
		t.Errorf("the writer's lock is at offset %d, want %d: it shares a cache line with "+
			"the root pointer that every reader loads", got, cacheLine)
	}
	if size := unsafe.Sizeof(Table{}); size%cacheLine != 0 {
		t.Errorf("a table is %d bytes, which is not a multiple of %d, so whatever the "+
			"allocator places after it can share the writer's line", size, cacheLine)
	}
}

// Thirteen levels of five bits cover a 64-bit hash, and the last of them is
// where a full hash collision has to be handled instead of branched on. Getting
// this constant wrong by one either loses the last bits of the hash or indexes
// past the end of it.
func TestStrideCoversTheWholeHash(t *testing.T) {
	if maxIndexDepth*stride >= 64 {
		t.Fatalf("level %d starts at bit %d, which is outside a 64-bit hash",
			maxIndexDepth, maxIndexDepth*stride)
	}
	if (maxIndexDepth+1)*stride < 64 {
		t.Fatalf("levels 0 to %d cover only %d bits, so %d bits of every hash are never "+
			"used and keys collide that need not",
			maxIndexDepth, (maxIndexDepth+1)*stride, 64-(maxIndexDepth+1)*stride)
	}
	if fanout != 32 || mask != 31 {
		t.Fatalf("fanout %d mask %d: the bitmap holds 32 branches", fanout, mask)
	}
}
