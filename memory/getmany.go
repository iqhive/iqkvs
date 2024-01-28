package memory

import (
	"context"
	"slices"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// batchWindow is how many keys one pass of the three-phase read works on.
//
// The window exists so that the scratch space is a fixed-size array the
// compiler can leave on the stack. A slice sized to the batch would be one
// allocation per call, which on a small batch costs more than the misses it
// overlaps are worth.
//
// Thirty-two is a bound on the stack frame rather than a measured optimum: the
// window has not itself been swept, and the number a different width would have
// to beat is in the benchmarks in getmany_test.go. A window is wanted at all
// because a processor tracks a fixed number of outstanding misses, so beyond
// some width the extra scratch is frame the batch pays for and never uses.
const batchWindow = 32

// batchGetter is the optional batched read on the engine seam.
//
// It is declared here rather than in the engine package because it is optional:
// a table that has nothing better to offer than a loop should not have to
// implement a method that is a loop, and Go's structural interfaces let the
// front end ask without the seam having to declare the question. This is the
// read-side counterpart of [engine.Engine.UpdateMany] and takes the same shape,
// hashes computed by the caller and one entry per key in input order.
//
// The results come back in two parallel slices rather than through a callback
// because a callback per key is an indirect call per key, and an indirect call
// between two lookups is exactly the kind of work that keeps the processor from
// having several misses outstanding at once. dst and found are both len(keys).
//
// No table implements this yet, so the fallback below is what actually runs.
// The interface is here so that a table which can genuinely overlap its probes,
// one that resolves a bucket address before it dereferences any of them, has
// somewhere to say so without the front end changing.
type batchGetter interface {
	GetMany(hs []uint64, keys []string, now int64, dst []engine.Record, found []bool)
}

// getMany is the three-phase batched read: hash every key, probe every key,
// then build every result. It is criterion 13, memory-level parallelism.
//
// What it costs, before what it buys. The three phases walk the same keys three
// times, so every key header is touched twice more than a single loop touches
// it. The scratch is 1312 bytes of arrays in a 1608-byte stack frame, and that
// frame is paid whether the call reads one key or a thousand, so a one-key
// GetMany carries the whole apparatus and overlaps nothing. Where a table
// implements [batchGetter] the scratch has to cross an interface call and is
// heap-allocated per call instead of living on the stack. Every call also pays
// one interface type assertion to find out whether the table has that method.
//
// What it buys, measured on this package's benchmarks rather than argued. On a
// store of a million entries a batch of thirty-two keys takes about two
// microseconds against the loop's 2.2, which is between eight and sixteen per
// cent depending on the run and was never worse than eight over six runs. On a
// store of a thousand entries there is no reliable difference: six per cent
// either way between runs, with no consistent sign. That is the shape decision
// point 41 predicted, worth a lot when the store is far larger than the cache
// and worth nothing when it is not, so the feature pays.
//
// It does not pay for the reason the criterion gives. Hashing every key
// before probing any is worth nothing on its own: with the value copy taken out
// the phased probes are consistently SLOWER than the interleaved ones, and
// fusing phase one into phase two, which the benchmarks keep as a third arm,
// matches the three-phase number on the large store and is a couple of
// nanoseconds per key better on the small one. What earns the ten per cent is
// the separation between the probes and the results, because building a result
// allocates, and an allocation between two probes is a long dependent chain
// sitting in the reorder window where the next miss could have been issued.
// Phase one is kept because the seam below hands a table its hashes, and
// because folding it away is a decision for the criterion's record rather
// than for this file.
//
// The context is checked once, at the start, not per key. This is memory: there
// is no round trip during which a cancellation could become relevant, and a
// check per key would be a shared load per key on the read path.
func (s *store) getMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}

	s.batches.Add(1)
	s.batchKeys.Add(uint64(len(keys)))

	// Grown once rather than by repeated appends, so that a caller who sized a
	// reusable buffer correctly gets the no-allocation batch the dst parameter
	// exists to offer, and one who did not pays for a single growth.
	dst = slices.Grow(dst, len(keys))

	// Read once for the whole batch. Reading it per key would let two keys in
	// one batch disagree about whether an entry has expired, which is a batch
	// that answers a question nobody asked.
	now := s.nowIfNeeded()

	// Counted as it goes rather than by walking the results afterwards, and
	// counted as a uint64 so that recording it needs no conversion a reader has
	// to check the range of.
	var hits uint64
	if bg, ok := s.table.(batchGetter); ok {
		dst, hits = s.getManyEngine(bg, keys, now, dst)
	} else {
		dst, hits = s.getManyPhased(keys, now, dst)
	}

	if s.cfg.Stats == StatsExact {
		s.gets.Add(uint64(len(keys)))
		s.hits.Add(hits)
		s.misses.Add(uint64(len(keys)) - hits)
	}
	return dst, nil
}

// getManyPhased is the fallback for a table that offers only a single-key Get.
//
// The three phases are separate loops over the same window rather than one loop
// body, so that phase two is nothing but probes: no result struct is built and
// no value is copied between two lookups. Keeping the allocation out from
// between the probes is where the whole measured gain comes from; see getMany.
//
// The scratch arrays never reach an interface call, which is what keeps them on
// the stack. Moving the engine path into its own function is not tidiness: an
// escaping slice in this one would put every batch's scratch on the heap,
// including the batches that never touch that path.
func (s *store) getManyPhased(keys []string, now int64, dst []iqkvs.GetResult) ([]iqkvs.GetResult, uint64) {
	var (
		hashes  [batchWindow]uint64
		records [batchWindow]engine.Record
		found   [batchWindow]bool
	)

	hits := uint64(0)
	for base := 0; base < len(keys); base += batchWindow {
		window := keys[base:min(base+batchWindow, len(keys))]

		// Phase one: pure arithmetic over the key bytes, touching nothing the
		// store owns.
		for i, k := range window {
			hashes[i] = s.table.Hash(k)
		}

		// Phase two: the probes, every address already known.
		for i, k := range window {
			records[i], found[i] = s.table.Get(hashes[i], k, now)
		}

		// Phase three: the results, by which point every value is resident.
		for i, k := range window {
			r := iqkvs.GetResult{Key: k, Found: found[i]}
			if found[i] {
				// A copy, because GetResult.Value belongs to the caller and may
				// be modified. GetString and View are the zero-copy reads and
				// say so in their names.
				r.Value = []byte(records[i].Val)
				hits++
			}
			dst = append(dst, r)
		}
	}
	return dst, hits
}

// getManyEngine is the path for a table that overlaps its own probes.
//
// It is the same three phases with phase one and phase two handed to the table,
// because a table that knows its own layout can resolve a bucket address for
// every key before it dereferences any of them, which the front end cannot do
// through a Get that returns a record.
func (s *store) getManyEngine(bg batchGetter, keys []string, now int64, dst []iqkvs.GetResult) ([]iqkvs.GetResult, uint64) {
	// Sized to the window rather than to the batch, so that a large batch is a
	// sequence of bounded calls instead of one allocation proportional to its
	// length. These escape into the interface call, which is the cost this path
	// pays and the fallback does not.
	hashes := make([]uint64, batchWindow)
	records := make([]engine.Record, batchWindow)
	found := make([]bool, batchWindow)

	hits := uint64(0)
	for base := 0; base < len(keys); base += batchWindow {
		window := keys[base:min(base+batchWindow, len(keys))]
		n := len(window)

		for i, k := range window {
			hashes[i] = s.table.Hash(k)
		}
		bg.GetMany(hashes[:n], window, now, records[:n], found[:n])

		for i, k := range window {
			r := iqkvs.GetResult{Key: k, Found: found[i]}
			if found[i] {
				r.Value = []byte(records[i].Val)
				hits++
			}
			dst = append(dst, r)
		}
	}
	return dst, hits
}
