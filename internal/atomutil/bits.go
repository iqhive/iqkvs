// Package atomutil supplies sequentially consistent bit operations.
package atomutil

import "sync/atomic"

func OrUint64(slot *atomic.Uint64, mask uint64) uint64 {
	for {
		old := slot.Load()
		if slot.CompareAndSwap(old, old|mask) {
			return old
		}
	}
}
func AndUint64(slot *atomic.Uint64, mask uint64) uint64 {
	for {
		old := slot.Load()
		if slot.CompareAndSwap(old, old&mask) {
			return old
		}
	}
}
