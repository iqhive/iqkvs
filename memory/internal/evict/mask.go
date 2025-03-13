package evict

import "sync/atomic"

// setMask publishes the update atomically so concurrent additions cannot
// lose one another's bits.
func setMask(word *atomic.Uint64, mask uint64) uint64 {
	for {
		old := word.Load()
		if word.CompareAndSwap(old, old|mask) {
			return old
		}
	}
}
