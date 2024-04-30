package evict

import (
	"testing"
)

// The slice-backed policies reclaim their dead queue slots by rebuilding, and
// the rebuild is on the write path. These benchmarks are the write path in the
// shape that makes it rebuild: a store whose entries leave by deletion or by
// expiry never evicts, so nothing consumes the queue from the front and the
// rebuild is the only thing that reclaims. That is the ordinary shape of a
// store holding entries with a time to live, and it is the case the rebuild was
// added for, so it is the case its cost has to be quoted on.

// benchChurn writes an entry and takes it away again, which is what an expiry
// sweep looks like to a policy.
func benchChurn(b *testing.B, insert, remove func(uint64)) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := range uint64(b.N) {
		insert(i)
		remove(i)
	}
}

func BenchmarkFIFOChurn(b *testing.B) {
	f := NewFIFO(Config{Capacity: 1 << 30})
	benchChurn(b, func(id uint64) { f.Insert(id, 1) }, f.Remove)
}

func BenchmarkS3FIFOChurn(b *testing.B) {
	s := NewS3FIFO(Config{Capacity: 1 << 30})
	benchChurn(b, func(id uint64) { s.Insert(id, 1) }, s.Remove)
}

// A store that keeps a resident set and churns around it is the more realistic
// shape: the queue holds the resident entries as well as the dead slots, so a
// rebuild copies work it will have to copy again.
func benchChurnResident(b *testing.B, resident int, insert, remove func(uint64)) {
	for id := range uint64(resident) {
		insert(id)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range uint64(b.N) {
		id := uint64(resident) + i
		insert(id)
		remove(id)
	}
}

func BenchmarkFIFOChurnAround1000(b *testing.B) {
	f := NewFIFO(Config{Capacity: 1 << 30})
	benchChurnResident(b, 1000, func(id uint64) { f.Insert(id, 1) }, f.Remove)
}

func BenchmarkS3FIFOChurnAround1000(b *testing.B) {
	s := NewS3FIFO(Config{Capacity: 1 << 30})
	benchChurnResident(b, 1000, func(id uint64) { s.Insert(id, 1) }, s.Remove)
}

// A caller that rewrites the same keys leaves a second slot for a key that is
// live, which is the one case a rebuild cannot resolve by asking whether an
// entry is still there. It is the case the map exists for, and this is where
// its cost is quoted.
func benchRewrite(b *testing.B, keys uint64, insert, remove func(uint64)) {
	for id := range keys {
		insert(id)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range uint64(b.N) {
		id := i % keys
		remove(id)
		insert(id)
	}
}

func BenchmarkFIFORewrite100(b *testing.B) {
	f := NewFIFO(Config{Capacity: 1 << 30})
	benchRewrite(b, 100, func(id uint64) { f.Insert(id, 1) }, f.Remove)
}

func BenchmarkS3FIFORewrite100(b *testing.B) {
	s := NewS3FIFO(Config{Capacity: 1 << 30})
	benchRewrite(b, 100, func(id uint64) { s.Insert(id, 1) }, s.Remove)
}
