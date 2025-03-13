package dir

import (
	"reflect"
	"runtime"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/swiss"
)

// candidate names one of the two tables this package builds. They share every
// line of code except the segment type, which is why a number that comes out
// the same for both has to be shown to be the same for a reason.
type candidate struct {
	name string
	new  func(Config) *Table
}

func candidates() []candidate {
	return []candidate{
		{"RM-D/map", New},
		{"RM-C/swiss", NewSwiss},
	}
}

// pointerWords counts the words the collector traces in a value of type ty.
//
// It exists so that the tests below count the structures rather than restate
// the constants they are checking. A field added to engine.Record, a second
// slice added to a swiss table, or a directory entry that stopped being an
// interface value all change this number without anybody having to remember to
// change a trait.
func pointerWords(ty reflect.Type) int {
	switch ty.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice,
		reflect.Map, reflect.Chan, reflect.Func:
		return 1
	case reflect.Interface:
		return 2
	case reflect.Struct:
		n := 0
		for f := range goutil.Fields(ty) {
			n += pointerWords(f.Type)
		}
		return n
	case reflect.Array:
		return ty.Len() * pointerWords(ty.Elem())
	default:
		return 0
	}
}

// Traits.GCPointersPerEntry decides how the collector's mark time scales with
// the store, and the bake-off ranks candidates on it. It used to be
// 2 + 1/segSize, a formula that agreed with itself and with nothing else, and
// dir_test.go's assertion restated the same formula, so the number could not be
// wrong and be noticed. It was wrong in three places at once: a directory entry
// is an interface value and costs two traced words rather than one, a swiss
// segment reaches two heap pointers a map segment does not, and the
// amortisation divided by a segment occupancy no segment reaches on average.
//
// This test counts each term from the type it describes.
func TestGCPointersPerEntryIsCountedFromTheStructure(t *testing.T) {
	// What one stored entry costs, in either segment type. Both segments store
	// the key beside an engine.Record, so the traced words are whatever those
	// two types hold.
	entry := pointerWords(reflect.TypeFor[string]()) + pointerWords(reflect.TypeFor[engine.Record]())
	if entry != entryPointers {
		t.Errorf("an entry holds %d traced words and the trait counts %d per entry", entry, entryPointers)
	}

	// What the directory costs per segment. This is the term that was reported
	// as one: an interface value is a type word and a data word, and the
	// collector traces both.
	if got := pointerWords(reflect.TypeFor[segment]()); got != segmentRefPointers {
		t.Errorf("a directory entry holds %d traced words and the trait counts %d per segment",
			got, segmentRefPointers)
	}

	// What each segment type adds beyond that reference. A swiss segment's
	// table holds its groups and its entries as slices, and both headers are
	// pointers the collector follows; its control groups hold no pointers, so
	// they add nothing here.
	swissWords := pointerWords(reflect.TypeFor[swiss.Table[engine.Record]]())
	if got := newSwissSeg(0).gcPointers(DefaultSegmentSize); got != swissWords {
		t.Errorf("a swiss segment claims %d traced words of its own and its table holds %d",
			got, swissWords)
	}
	if swissWords != 2 {
		t.Errorf("a swiss table now holds %d traced words rather than the two slice headers "+
			"this trait is built on", swissWords)
	}
	// A Go map's structure belongs to the runtime, so it is counted by
	// measuring rather than by reflection, which
	// TestAMapSegmentCostsTheCollectorMoreThanItReported does. What matters
	// here is that the shared code takes the answer from the segment type.
	mapWords := newMapSeg(0).gcPointers(DefaultSegmentSize)
	if mapWords <= swissWords {
		t.Errorf("a map segment claims %d traced words of its own against a swiss segment's %d, "+
			"which is the ordering the measurement contradicts", mapWords, swissWords)
	}

	// And the trait itself, assembled from the counted parts rather than from
	// the expression in Traits.
	for _, c := range candidates() {
		t.Run(c.name, func(t *testing.T) {
			const segSize = DefaultSegmentSize
			perSegment := segmentRefPointers
			switch c.name {
			case "RM-C/swiss":
				perSegment += swissWords
			default:
				perSegment += mapWords
			}
			want := float64(entry) + float64(perSegment)/(meanOccupancyShare*segSize)
			if got := c.new(Config{Shards: 1, SegmentSize: segSize}).Traits().GCPointersPerEntry; got != want {
				t.Errorf("GCPointersPerEntry = %v, and the structure comes to %v", got, want)
			}
		})
	}
}

// The pairing exists so that the comparison between RM-C and RM-D measures the
// segment type, and the collector cost of a segment is the only difference
// between the two that this trait can express. Reporting one number for both
// erased it, and because the two tables are built by the same constructor from
// the same fields, a fix that put the per-segment count anywhere but on the
// segment type would erase it again. This is the assertion that says the column
// still separates them, and in which direction: the fix that stopped the two
// being equal put them the wrong way round for a round, by counting the swiss
// segment's structure and nothing of the map's.
func TestTheTwoCandidatesDoNotReportTheSameCollectorCost(t *testing.T) {
	const segSize = 64
	mapped := New(Config{Shards: 1, SegmentSize: segSize}).Traits().GCPointersPerEntry
	swissed := NewSwiss(Config{Shards: 1, SegmentSize: segSize}).Traits().GCPointersPerEntry

	if mapped == swissed {
		t.Fatalf("both candidates report %v pointers per entry, which erases the only "+
			"garbage-collector difference the pairing exists to show", mapped)
	}
	if mapped <= swissed {
		t.Errorf("the map segments report %v and the swiss segments %v, but a map segment of this "+
			"size reaches a runtime directory, a table and a group array where a swiss segment "+
			"reaches two slice headers", mapped, swissed)
	}
}

// The per-segment term is divided by what a segment holds, and the constant
// that says so is the one term of the trait that no type declaration can pin.
// The directory doubles when the mean occupancy passes SegmentSize, so
// occupancy sweeps from half of it to all of it and back, and dividing by
// SegmentSize itself would quote the fullest instant of that sweep as the
// steady state. This fills a shard across three whole doublings and measures
// the mean, so that meanOccupancyShare is a measurement and not a guess.
func TestSegmentsHoldTheShareTheTraitAmortisesOver(t *testing.T) {
	const (
		segSize = 16
		// One entry per segment at the configured occupancy, so the first
		// sample is taken immediately after a doubling and the last one
		// immediately before the next: exactly three complete cycles, which is
		// what makes the mean below the mean of the sweep rather than of an
		// arbitrary window.
		start = 64 * segSize
		total = 8 * start
	)

	for _, c := range candidates() {
		t.Run(c.name, func(t *testing.T) {
			tbl := c.new(Config{Shards: 1, SegmentSize: segSize})
			var (
				sum         float64
				samples     int
				lowest      = 1.0
				highest     float64
				measureFrom = start
			)
			for i := 1; i <= total; i++ {
				write(t, tbl, "key-"+strconv.Itoa(i), "v")
				if i <= measureFrom {
					continue
				}
				d := tbl.shards[0].dir.Load()
				share := float64(d.n) / float64(len(d.segs)*segSize)
				sum += share
				samples++
				lowest = min(lowest, share)
				highest = max(highest, share)
			}

			mean := sum / float64(samples)
			if mean < meanOccupancyShare-0.02 || mean > meanOccupancyShare+0.02 {
				t.Errorf("segments held %.4f of the configured size on average over %d writes, "+
					"and the trait amortises over %.4f", mean, samples, meanOccupancyShare)
			}
			// The sweep itself, so that a failure above says which end moved.
			if lowest > 0.55 || highest < 0.95 {
				t.Errorf("occupancy swept %.4f to %.4f of the configured size, not the half to "+
					"whole this constant is the mean of", lowest, highest)
			}

			// The share above is a directory-wide mean, and it is only what a
			// segment holds if the entries reach the whole directory. A
			// widening that allocated segments it then never addressed would
			// report this same mean while every segment it did address held a
			// multiple of it.
			requireEverySegmentAddressed(t, tbl, strconv.Itoa(total)+" writes one at a time")
		})
	}
}

// A widening addresses every segment it allocates, by both of the routes a
// directory here widens by.
//
// The check above rides on a test that writes one key at a time, and a single
// write can only ever take a shard one doubling past its occupancy. An atomic
// batch applies all of its keys into one generation and publishes once, so it
// can take a shard several doublings past in one widening, and that is the
// arithmetic with two numbers in it: how many segments to allocate, and how many
// of them the mask reaches. Watching only the single-write route meant a directory that
// allocated the segments the entries needed and addressed one doubling of them
// passed this package entire.
//
// Nothing else notices such a directory. The counts, the reads, the walks, the
// widening schedule and the reported occupancy all stay exactly right, because
// every one of them goes through the same mask. What is wrong is the segment a
// write clones, which is then a multiple of the occupancy the caller configured
// and grows with every doubling the mask is behind.
//
// One shard, so that the keys land in the one directory being watched, and the
// default occupancy, so that a batch of a few hundred keys is several doublings.
func TestAWideningAddressesEverySegmentItAllocates(t *testing.T) {
	const size = DefaultSegmentSize

	for _, c := range candidates() {
		t.Run(c.name+"/one write at a time", func(t *testing.T) {
			tbl := c.new(Config{Shards: 1, SegmentSize: size})
			// Past three doublings, one write at a time, so that the route is
			// exercised more than once and every one of them is a write that
			// could only ever be one doubling behind.
			for i := range 4*size + 1 {
				write(t, tbl, "key-"+strconv.Itoa(i), "v")
			}
			stats := &iqkvs.Stats{}
			tbl.Stats(stats)
			if stats.Resizes != 3 {
				t.Fatalf("the directory widened %d times over %d writes at an occupancy of %d, "+
					"and this route is one doubling per widening", stats.Resizes, 4*size+1, size)
			}
			requireEverySegmentAddressed(t, tbl, "writes one at a time past three doublings")
		})

		t.Run(c.name+"/a batch of several doublings", func(t *testing.T) {
			tbl := c.new(Config{Shards: 1, SegmentSize: size})
			keys := make([]string, 8*size)
			for i := range keys {
				keys[i] = "key-" + strconv.Itoa(i)
			}
			hs := make([]uint64, len(keys))
			for i, k := range keys {
				hs[i] = tbl.Hash(k)
			}
			if _, err := tbl.UpdateMany(hs, keys, 0,
				func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: "v"}, engine.ActionSet, nil
				}, true); err != nil {
				t.Fatalf("writing %d keys as one batch: %v", len(keys), err)
			}

			// One widening covering the lot, which is what makes this the other
			// route rather than a slower version of the first.
			stats := &iqkvs.Stats{}
			tbl.Stats(stats)
			if stats.Resizes != 1 {
				t.Fatalf("the batch widened the directory %d times, and this route exists to "+
					"cover the widening that covers several doublings at once", stats.Resizes)
			}
			requireEverySegmentAddressed(t, tbl, "one batch of "+strconv.Itoa(len(keys))+" keys")
		})
	}
}

// requireEverySegmentAddressed checks that a shard's directory addresses every
// segment it holds, and that its entries reach them.
//
// Two halves, because they are two failures. The mask is what a hash is taken
// through, so a directory whose mask is narrower than its segments has paid for
// width no key can reach at all; entries reaching most of the segments is the
// weaker statement that the width it can reach is width it uses. Three quarters
// rather than every segment, because which segment a key lands in is the
// hasher's business and one empty segment is not a fault.
func requireEverySegmentAddressed(t *testing.T, tbl *Table, after string) {
	t.Helper()
	d := tbl.shards[0].dir.Load()

	if d.mask+1 != uint64(len(d.segs)) {
		t.Fatalf("the directory holds %d segments and its mask addresses %d of them after %s, "+
			"so the rest is width the table paid for, clones on every write and cannot use",
			len(d.segs), d.mask+1, after)
	}

	occupied := 0
	for _, seg := range d.segs {
		if seg.len() > 0 {
			occupied++
		}
	}
	if occupied*4 < len(d.segs)*3 {
		t.Errorf("%d of the %d segments hold anything after %s, so the entries reach part of "+
			"the directory and the rest is width the table paid for, clones on every write and "+
			"does not use", occupied, len(d.segs), after)
	}
}

// heapObjects returns how many heap objects build allocates, as the smallest
// count seen over several runs.
//
// It is the smallest rather than the last because Mallocs counts the whole
// process: anything else allocating during a run can only add to the delta, so
// the minimum over a handful of runs is the structure and the rest is noise.
func heapObjects(build func() any) int {
	best := -1
	for range 16 {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		v := build()
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(v)
		if n := int(after.Mallocs - before.Mallocs); best < 0 || n < best {
			best = n
		}
	}
	return best
}

// filledKeys are allocated once and shared by every segment a measurement
// builds, so that a measured object count is the segment's structure and not
// the keys stored in it.
func filledKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "key/" + strconv.Itoa(i)
	}
	return keys
}

// A map segment used to report that its own structure cost the collector
// nothing, on the argument that a Go map's shape belongs to the runtime and a
// count invented here would be a guess. The count is not a guess if it is
// measured, and measuring it says two things the trait had wrong: a map
// segment's structure is not free, and it is larger than the swiss segment the
// trait was reporting as the more expensive of the two.
//
// The measurement is the number of heap objects a segment allocates, with the
// keys allocated in advance so that only the structure is counted. Every one of
// those objects is reached by a pointer held in the structure, and the first of
// them is the header the directory's own reference already points at, so the
// words this segment adds beyond that reference are one per object after the
// first.
//
// The check is a real one because it comes from the runtime rather than from
// this package: a release that changed the small-map boundary, dropped the
// table between the header and the groups, or added an object would fail here
// rather than quietly move a column the bake-off ranks candidates on.
func TestAMapSegmentCostsTheCollectorMoreThanItReported(t *testing.T) {
	keys := filledKeys(4096)
	build := func(newSeg func(int) segment, hint int) func() any {
		return func() any {
			seg := newSeg(hint)
			for i := range hint {
				seg.put(uint64(i), keys[i], engine.Record{})
			}
			return seg
		}
	}

	// The sizes at which the count is exact: a map this small holds its
	// entries in one group under the header, and a map from there up to what
	// one runtime table holds reaches one table and one group array.
	for _, hint := range []int{4, mapGroupSlots, mapGroupSlots + 1, DefaultSegmentSize, 512} {
		objects := heapObjects(build(newMapSeg, hint))
		traced := objects - 1
		if got := newMapSeg(hint).gcPointers(hint); got != traced {
			t.Errorf("a map segment hinted at %d entries occupies %d heap objects; the collector "+
				"traces one word per object beyond the header, which comes to %d, and the segment "+
				"claims %d", hint, objects, traced, got)
		}
	}

	// The same measurement against the segment type whose count is known
	// independently, which is what says the method of counting is sound: the
	// swiss table's two words are the two slice headers
	// TestGCPointersPerEntryIsCountedFromTheStructure reads off the type.
	swissObjects := heapObjects(build(newSwissSeg, DefaultSegmentSize))
	if got := newSwissSeg(0).gcPointers(DefaultSegmentSize); got != swissObjects-1 {
		t.Errorf("a swiss segment occupies %d heap objects and claims %d traced words, so counting "+
			"objects is not counting what the segments claim", swissObjects, got)
	}
	mapObjects := heapObjects(build(newMapSeg, DefaultSegmentSize))
	if mapObjects <= swissObjects {
		t.Errorf("at the default segment size a map segment occupies %d heap objects and a swiss "+
			"segment %d, which is the ordering this test exists to hold the trait to",
			mapObjects, swissObjects)
	}

	// And the sizes at which it is deliberately a floor: a segment hinted past
	// what one table holds grows a directory of several, and the count does not
	// follow it. What must hold is the direction, that the figure understates
	// the map rather than overstating it, because the trait is read as a
	// comparison and an overstatement here would flatter RM-C.
	for _, hint := range []int{1024, 4096} {
		objects := heapObjects(build(newMapSeg, hint))
		if got := newMapSeg(hint).gcPointers(hint); got >= objects-1 {
			t.Errorf("a map segment hinted at %d entries occupies %d heap objects and claims %d "+
				"traced words, which is no longer the floor its documentation promises",
				hint, objects, got)
		}
	}
}
