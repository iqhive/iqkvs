package dir

import (
	"reflect"
	"runtime"
	"strconv"
	"testing"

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
		{
			fieldType := ty

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount; fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				n += pointerWords(f.Type)

			}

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
	entry := pointerWords(goutil.TypeFor[string]()) + pointerWords(goutil.TypeFor[engine.Record]())
	if entry != entryPointers {
		t.Errorf("an entry holds %d traced words and the trait counts %d per entry", entry, entryPointers)
	}

	// What the directory costs per segment. This is the term that was reported
	// as one: an interface value is a type word and a data word, and the
	// collector traces both.
	if got := pointerWords(goutil.TypeFor[segment]()); got != segmentRefPointers {
		t.Errorf("a directory entry holds %d traced words and the trait counts %d per segment",
			got, segmentRefPointers)
	}

	// What each segment type adds beyond that reference. A swiss segment's
	// table holds its groups and its entries as slices, and both headers are
	// pointers the collector follows; its control groups hold no pointers, so
	// they add nothing here.
	swissWords := pointerWords(goutil.TypeFor[swiss.Table[engine.Record]]())
	if got := newSwissSeg(0).gcPointers(DefaultSegmentSize); got != swissWords {
		t.Errorf("a swiss segment claims %d traced words of its own and its table holds %d",
			got, swissWords)
	}
	if swissWords != 2 {
		t.Errorf("a swiss table now holds %d traced words rather than the two slice headers "+
			"this trait is built on", swissWords)
	}

	mapWords := newMapSeg(0).gcPointers(DefaultSegmentSize)

	// And the trait itself, assembled from the counted parts rather than from
	// the expression in Traits.
	for _, c := range candidates() {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				const segSize = DefaultSegmentSize
				perSegment := segmentRefPointers
				if c.name == "RM-C/swiss" {
					perSegment += swissWords
				} else {
					perSegment += mapWords
				}
				want := float64(entry) + float64(perSegment)/(meanOccupancyShare*segSize)
				if got := c.new(Config{Shards: 1, SegmentSize: segSize}).Traits().GCPointersPerEntry; got != want {
					t.Errorf("GCPointersPerEntry = %v, and the structure comes to %v", got, want)
				}
			})
		}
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
		c := c
		{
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
			})
		}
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

	for remaining := 16; remaining > 0; remaining-- {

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

// Bucket-array accounting needs a separate structural check.
// Count structural objects independently so a future runtime change cannot
// silently leave the lower bound larger than the structure it describes.
func TestBucketMapSegmentStructuralFloor(t *testing.T) {
	keys := filledKeys(4096)
	for _, hint := range []int{4, 8, 9, 32, 52, 64, 256, 512, 1024, 4096} {
		hint := hint
		{
			objects := heapObjects(func() any {
				seg := newMapSeg(hint)
				for i := 0; i < hint; i++ {
					seg.put(uint64(i), keys[i], engine.Record{})
				}
				return seg
			})
			reported := newMapSeg(hint).gcPointers(hint)
			if reported < 1 || reported > objects-1 {
				t.Errorf("hint %d: structural floor %d exceeds %d references between %d objects", hint, reported, objects-1, objects)
			}
			// One bucket fits these cases without any overflow growth.
			if hint <= 8 && reported != objects-1 {
				t.Errorf("hint %d: floor %d differs from initial structure %d", hint, reported, objects-1)
			}
		}
	}
}
