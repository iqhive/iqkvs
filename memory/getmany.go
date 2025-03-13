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
// Thirty-two is a bound on the stack frame rather than a measured optimum. The
// benchmarks in getmany_test.go measure the batch at this width only, because
// the width is the size of the scratch arrays and cannot be varied without
// changing this constant, so sweeping it means editing this line and running
// them again rather than adding a case. A window is wanted at all because a
// processor tracks a fixed number of outstanding misses, so beyond some width
// the extra scratch is frame the batch pays for and never uses.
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
// it. The scratch is 1312 bytes of arrays, which is thirty-two hashes,
// thirty-two records of thirty-two bytes and thirty-two flags, and all of it
// lives in getManyPhased's stack frame, which is therefore at least that large.
// Those are the compiler's numbers rather than a machine's, and
// TestTheBatchScratchIsTheSizeTheCommentSays keeps them from drifting away from
// this sentence. The frame is paid whether the call reads one key or a
// thousand, so a one-key GetMany carries the whole apparatus and overlaps
// nothing. Where a table implements [batchGetter] the
// scratch has to cross an interface call and is heap allocated per call instead
// of living on the stack, which is three allocations a call rather than none.
// Every call also pays one interface type assertion to find out whether the
// table has that method.
//
// What the shape is for, structurally, which is the part of this that is not a
// measurement. Phase two issues every probe in the window before phase three
// asks for any of their results, and nothing between two probes depends on what
// the first one returned, so a probe that misses the cache is still outstanding
// while the next is issued. A single loop cannot have that property whatever
// the machine: it builds a result out of one record, which allocates, before it
// asks for the next key, so each miss is waited on before the following one is
// issued. That is a claim about the order of the instructions rather than about
// any run of them, and it is the only reason to prefer this shape.
//
// What the shape is worth is a quantity, and no quantity is written down here.
// Not a ratio, not a spread, not an ordering between the arms. The differences
// in question are narrower than the run-to-run spread of the machine this is
// developed on, so a sentence claiming one is a sentence the next campaign
// contradicts, and several rounds of review here wrote such sentences and each
// was refuted by the next reader's own measurement. The repository already has
// the place where a quantity is settled, on a machine that can hold still and
// with a protocol that does not depend on who ran it: batched lookup, criterion
// 13 and the batch result shape. What belongs here is what the arms are and what each one
// would be evidence of.
//
// The arms are in getmany_test.go, and they differ in one thing each:
//
//   - Loop hashes, probes and builds one key at a time. It is the shape this
//     code had before the criterion. It has everything to gain where a
//     probe is a cache hit, because then there is no miss to overlap and the
//     three phases are three passes over the same keys for no return.
//   - Phased is the shipping shape above. It has everything to gain where a
//     probe is a trip to main memory, because several such trips are then in
//     flight at once rather than one at a time.
//   - Fused hashes and probes in one loop and still builds its results in a
//     pass of their own, which splits the difference between the other two and
//     attributes it. If it matches Phased, phase one buys nothing and what pays
//     is keeping the allocator out from between the probes; if it beats Phased,
//     phase one is worse than nothing.
//
// Phase one is kept whichever way that comes out, because the seam above hands
// a table its hashes and a table that overlaps its own probes needs them, and
// because folding it away is a decision for the criterion's record rather
// than for this file.
//
// None of this settles the criterion. The criterion is recorded in
// the batch result shape under Selection criterion, at a larger store and a wider batch than
// any benchmark in getmany_test.go runs, so nothing measured here can meet it
// or fail it whatever it comes to. batched lookup on a reference machine has to
// answer it, which is why the batch result shape is provisional until it does.
//
// The context is checked once, at the start, not per key. This is memory: there
// is no round trip during which a cancellation could become relevant, and a
// check per key would be a shared load per key on the read path.
func (s *store) getMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}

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
	switch bg, ok := s.table.(batchGetter); {
	case ok:
		dst, hits = s.getManyEngine(bg, keys, now, dst)
	default:
		dst, hits = s.getManyPhased(keys, now, dst)
	}

	// Every counter this path touches is behind the gate, the two batch
	// counters included. They were outside it, which made a read with
	// statistics off perform two atomic read-modify-writes on lines every
	// reader of this store shares: the one place in the library where a read
	// wrote to shared memory whether or not the caller asked for the number,
	// and precisely what [StatsOff] exists to refuse. The write side counts its
	// batches unconditionally because a write is already writing to shared
	// memory and one more counter on it changes nothing, which is why Batches
	// means every write batch and only the read batches the mode counted.
	//
	// Why the gate is right is structural, and no reading is needed for it. An
	// atomic read-modify-write is a write to a line that every reader of this
	// store shares, so the line has to be held exclusively by whichever core
	// writes it next and cannot be resident in the others while that happens.
	// That is a cost the read path pays only because a counter is there, it is
	// paid by readers who asked for no counting, and it grows with the number
	// of cores reading rather than staying where one core's reading of it
	// leaves it.
	//
	// The whole batch is one operation to the counters, whatever its length,
	// so what a counted batch pays is charged once per call rather than once
	// per key, which says which direction it moves in: divided by the batch's
	// length, so its share of a call is largest at one key and smallest at a
	// full window. It does not become nothing at any length, because a call
	// still records itself however many keys it read, and a caller reading a
	// handful of keys at a time is nearer the one-key end than the window.
	// What one operation costs is the mode's to decide: [StatsExact] writes
	// one stripe of a set padded per processor, and [StatsSampled] draws a
	// per-thread word and writes nothing at all unless the draw selects this
	// batch, in which case it is counted in full.
	//
	// The engine families differ in what this is added to, and neither of them
	// escapes it. A copy-on-write read writes nothing to shared memory at all,
	// so a counter outside the gate is the only shared write on that read path
	// and the whole of it. A striped read already takes a shard lock, which is
	// itself a read-modify-write on a shared line, so a counter there is one
	// more of something the read was doing anyway. The gate is unconditional
	// because what the caller asked for is the same on both: no counting.
	//
	// BenchmarkGetManyReadOnlyContention is the arm that can see any of this,
	// with every core on the machine reading one small store, and what it comes
	// to belongs in batched lookup's record on a machine that can hold still: it is a
	// property of how many cores are writing the line and of what else the
	// machine is doing, not of this code.
	if s.countsReads {
		s.counters.Batch(hits, uint64(len(keys))-hits)
	}
	return dst, nil
}

// getManyPhased is the fallback for a table that offers only a single-key Get.
//
// The three phases are separate loops over the same window rather than one loop
// body, so that phase two is nothing but probes: no result struct is built and
// no value is copied between two lookups, and every probe in the window is
// issued before any of them is needed. What that is worth, and what settles it,
// is [store.getMany]'s comment.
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
	// Sized to the window rather than to the batch, and made once for the call
	// rather than once for each window, so that a batch of any length costs the
	// same three allocations. They escape into the interface call, which is the
	// cost this path pays and the fallback does not. Writing them as stack arrays
	// and slicing those into the call does not avoid it and has been tried: the
	// compiler reports all three moved to heap and the allocation count is
	// unchanged, because escape analysis cannot see through a method it will not
	// know until run time. Keeping them on the stack means not handing the table
	// a slice at all, which is the seam.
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
