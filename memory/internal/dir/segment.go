package dir

import (
	"maps"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/swiss"
)

// segment is one independently rebuilt piece of a shard's keyspace.
//
// A published segment is immutable. Every write clones the one segment it
// touches and publishes a directory pointing at the clone, so a reader that
// already loaded a directory keeps reading the segments it found there for as
// long as it holds it, however many generations the writer has published since.
// The methods that mutate are therefore only ever called on a clone that no
// reader can reach.
//
// The interface is what lets RM-C and RM-D be one body of code with one set of
// bugs, which is the only way the comparison between them measures the segment
// type rather than the maturity of two separate engines. It is not free: an
// interface element is two words rather than one, so the directory a write
// clones is twice the size it would be with a concrete segment, and the lookup
// through it is an indirect call the compiler cannot inline into the read path.
// Both costs are stated in the package doc because the bake-off is measuring
// them.
type segment interface {
	// get returns the record stored under key, whose hash is h.
	get(h uint64, key string) (engine.Record, bool)
	// put stores a record. It is only called on an unpublished clone.
	put(h uint64, key string, r engine.Record)
	// del removes a key. It is only called on an unpublished clone.
	del(h uint64, key string)
	// rang visits every entry until fn returns false, and reports whether it
	// finished. The caller needs the distinction, because a Range that has been
	// asked to stop must not go on to the next segment.
	rang(fn func(key string, r engine.Record) bool) bool
	// len returns the number of entries, including any that have expired but
	// have not yet been swept.
	len() int
	// indexBytes returns what this segment's own index costs, which for a
	// swiss table is its control groups and its slot array and for a Go map is
	// unknowable from outside.
	//
	// It exists because Stats.IndexBytes was reporting only the directory's
	// pointer array, which for the swiss segments is under two per cent of the
	// index: measured on two hundred thousand entries the real figure was
	// sixty-four times what was reported. A column that means one thing for one
	// candidate and another for the next cannot rank them.
	indexBytes() int64
	// gcPointers returns how many words the collector traces to walk this
	// segment's own structure, not counting the entries in it and not counting
	// the directory's reference to it. The argument is the hint the directory
	// builds its segments with, because one of the two segment types has a
	// structure that depends on it and the other does not, and that asymmetry
	// is a real difference between the candidates rather than a wart.
	//
	// It is on the interface because it is the only garbage-collector
	// difference between RM-C and RM-D, and everything else about the two is
	// deliberately the same code. A number kept in the shared table instead
	// would be the same number for both by construction, which is exactly the
	// mistake this method exists to make impossible.
	gcPointers(hint int) int
	// clone returns an independent copy, which is what a write publishes.
	clone() segment
}

// mapGroupSlots is how many entries the Go runtime fits in one group, which is
// the size below which a map keeps its entries directly under its header and
// above which it grows a table to hold them.
//
// It is named here because a map segment's collector cost turns on it, and it
// is checked rather than trusted: TestAMapSegmentCostsTheCollectorMoreThanItReported
// counts the objects a segment of each size allocates, so a release that moved
// this boundary would fail that test rather than quietly change a column the
// bake-off ranks on.
const mapGroupSlots = 8

// mapSeg is a segment backed by a plain Go map, which is RM-D.
//
// A map is what RM-B clones per shard, so building the directory on one isolates
// the directory from the segment type: RM-D against RM-B is a measurement of
// what splitting a shard into segments buys, with everything else held equal.
type mapSeg map[string]engine.Record

// newMapSeg returns an empty map segment sized for hint entries.
func newMapSeg(hint int) segment { return make(mapSeg, hint) }

// get returns the record stored under key. The hash is unused because the map
// hashes the key itself, which is one of the two things RM-C exists to avoid.
func (m mapSeg) get(_ uint64, key string) (engine.Record, bool) {
	r, ok := m[key]
	return r, ok
}

func (m mapSeg) put(_ uint64, key string, r engine.Record) { m[key] = r }

func (m mapSeg) del(_ uint64, key string) { delete(m, key) }

func (m mapSeg) len() int { return len(m) }

// indexBytes returns zero, because a Go map does not say what its buckets cost
// and guessing would put an invented number in a column the bake-off ranks on.
//
// The consequence is that the two segment types report different things here,
// which the field's documentation states: the swiss figure is its real index,
// the map figure is the directory alone. Comparing the two on this column
// compares what is knowable, not what is there.
func (m mapSeg) indexBytes() int64 { return 0 }

// gcPointers returns what a map segment's own structure costs the collector,
// which is not the zero this used to report and not the smaller of the two
// candidates either.
//
// It used to return zero on the same argument indexBytes returns zero on, that
// a Go map's shape belongs to the runtime, with the conclusion that this made
// the gap between RM-D and RM-C a lower bound. The conclusion inverts: a term
// missing from the number being subtracted makes the reported gap too large,
// not too small. Worse, the omitted term is bigger than the gap. Counting the
// heap objects a segment allocates, a map sized past a single group occupies
// four of them, the header, the directory, one table and its group array,
// which the collector reaches through three pointer words: the header's
// directory pointer, the directory's one table pointer, and that table's
// pointer to its groups. A swiss segment occupies three objects reached
// through two words. So RM-D is the more expensive of the pair per segment,
// where the trait was reporting RM-C as two words worse.
//
// A map that fits in one group holds its entries directly under the header's
// directory pointer with no table in between, which is the one word this
// returns for a hint that small.
//
// What is still uncounted is the split directory: past what one runtime table
// holds, the map grows a directory of several tables and pays two more words
// for each, measured at five words for a segment hinted at a thousand entries
// and seventeen at four thousand. That makes this a floor, so the gap the
// trait now shows in RM-C's favour is a lower bound on the real one. The
// entries themselves are counted per entry rather than here, and the group
// arrays hold nothing else the collector follows.
// TestAMapSegmentCostsTheCollectorMoreThanItReported measures every figure
// above from the runtime rather than trusting this paragraph.
func (m mapSeg) gcPointers(hint int) int {
	if hint <= mapGroupSlots {
		return 1
	}
	return 3
}

func (m mapSeg) rang(fn func(string, engine.Record) bool) bool {
	for k, r := range m {
		if !fn(k, r) {
			return false
		}
	}
	return true
}

func (m mapSeg) clone() segment { return maps.Clone(m) }

// swissSeg is a segment backed by an open-addressed SWAR-probed table, which is
// RM-C.
//
// The point of the pairing is that this segment clones without rehashing and
// walks its entries in one dense vector, while the map segment rehashes nothing
// on clone either but scatters its entries across buckets. Which of the two
// wins at a given segment size is exactly what the bake-off is for.
//
// The struct holds a single pointer, so it is stored directly in the interface
// value and putting one in the directory allocates nothing.
type swissSeg struct{ tbl *swiss.Table[engine.Record] }

// newSwissSeg returns an empty swiss segment sized for hint entries.
func newSwissSeg(hint int) segment { return swissSeg{tbl: swiss.New[engine.Record](hint)} }

func (s swissSeg) get(h uint64, key string) (engine.Record, bool) { return s.tbl.Get(h, key) }

func (s swissSeg) put(h uint64, key string, r engine.Record) { s.tbl.Put(h, key, r) }

func (s swissSeg) del(h uint64, key string) { s.tbl.Delete(h, key) }

func (s swissSeg) len() int { return s.tbl.Len() }

// indexBytes returns the segment's control groups, which are the bulk of what
// a swiss table costs beyond its records.
func (s swissSeg) indexBytes() int64 { return s.tbl.IndexBytes() }

// gcPointers returns the two slice headers a swiss table holds, its groups and
// its entries, which the collector must trace on top of the directory's
// reference to the segment. The control groups themselves hold no pointers, so
// the index this segment type adds is invisible to the collector and does not
// offset the two.
//
// The hint is ignored because a swiss table is one struct with two slices at
// every size, which is the whole of the difference between this count and the
// map segment's: this one cannot grow a structure the collector has to walk.
func (s swissSeg) gcPointers(int) int { return 2 }

func (s swissSeg) rang(fn func(string, engine.Record) bool) bool {
	complete := true
	s.tbl.Range(func(k string, r engine.Record) bool {
		if !fn(k, r) {
			complete = false
			return false
		}
		return true
	})
	return complete
}

func (s swissSeg) clone() segment { return swissSeg{tbl: s.tbl.Clone()} }
