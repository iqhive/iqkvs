package sqlkv

import (
	"bytes"
	"testing"
)

// TestTheArenaHandsOutBytesNobodyElseWrites holds the arena's promise: each
// slice is a copy, never nil, capped at its own length so an append cannot
// reach the next one, and a large copy is an allocation of its own.
func TestTheArenaHandsOutBytesNobodyElseWrites(t *testing.T) {
	var a arena
	empty := a.copy(nil)
	if empty == nil || len(empty) != 0 {
		t.Fatalf("an empty copy is %v; want a non-nil empty slice", empty)
	}
	src := []byte("first")
	first := a.copy(src)
	second := a.copy([]byte("second"))
	src[0] = 'X'
	if string(first) != "first" {
		t.Fatalf("the copy changed with its source: %q", first)
	}
	if cap(first) != len(first) {
		t.Fatalf("a copy's capacity runs past it: len %d cap %d", len(first), cap(first))
	}
	_ = append(first, "!!!!!!"...)
	if string(second) != "second" {
		t.Fatalf("an append to one copy ran into the next: %q", second)
	}
	big := a.copy(bytes.Repeat([]byte{1}, arenaLarge+1))
	if cap(big) != arenaLarge+1 {
		t.Fatalf("a large copy shares a chunk: cap %d", cap(big))
	}
	if s := a.string([]byte("key")); s != "key" {
		t.Fatalf("string = %q", s)
	}
}
