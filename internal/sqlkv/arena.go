package sqlkv

import "github.com/iqhive/iqkvs/internal/unsafeutil"

// arenaChunk is the size of one of an arena's shared buffers.
const arenaChunk = 8 << 10

// arenaLarge is the size above which a copy gets an allocation of its own
// rather than a share of a chunk, so that a large value never keeps a chunk
// of small ones alive, nor the other way round.
const arenaLarge = arenaChunk / 4

// arena hands out the bytes of the keys, values and version tokens a page of
// rows returns from a few shared buffers rather than one allocation each.
// Every slice it returns is the caller's for good: it is never written
// again, its capacity ends where it does, so an append reallocates rather
// than running into the next one, and the strings it makes alias bytes
// nothing else holds. What it costs is retention: one entry a caller keeps
// keeps its chunk, at most arenaChunk bytes, reachable.
type arena struct{ buf []byte }

// grab returns n fresh bytes for the caller to fill.
func (a *arena) grab(n int) []byte {
	if n > arenaLarge {
		return make([]byte, n)
	}
	if a.buf == nil || cap(a.buf)-len(a.buf) < n {
		a.buf = make([]byte, 0, arenaChunk)
	}
	start := len(a.buf)
	a.buf = a.buf[:start+n]
	return a.buf[start : start+n : start+n]
}

// copy returns a copy of b, never nil, so that an empty value stays a value.
func (a *arena) copy(b []byte) []byte {
	out := a.grab(len(b))
	copy(out, b)
	return out
}

// string returns b as a string that owns its bytes.
func (a *arena) string(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafeutil.String(a.copy(b))
}
