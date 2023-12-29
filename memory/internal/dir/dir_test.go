package dir_test

import (
	"strconv"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/memory/internal/dir"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
)

// builder names one of the two candidates. They differ only in the segment
// type, so every test below runs against both: a property that held for one
// segment and not the other would be a property of the segment and not of the
// directory, and this is the only place that distinction can be seen.
type builder struct {
	name string
	new  func(dir.Config) *dir.Table
}

func builders() []builder {
	return []builder{
		{"RM-D/map", dir.New},
		{"RM-C/swiss", dir.NewSwiss},
	}
}

func TestTable(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				enginetest.Run(t, func(*testing.T) engine.Engine {
					return b.new(dir.Config{Shards: 4})
				})
			})
		}
	}
}

// One shard and one entry per segment is the worst case for both costs this
// design trades: every write clones the directory, and the directory doubles
// constantly. It is also the configuration in which an ordering or accounting
// bug has nowhere to hide, because almost every write resizes.
func TestTinySegments(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				enginetest.Run(t, func(*testing.T) engine.Engine {
					return b.new(dir.Config{Shards: 1, SegmentSize: 1})
				})
			})
		}
	}
}

// A directory sized up front must behave exactly as one that grew into the same
// shape, or the store's contents would depend on a capacity hint.
func TestPresizedDirectory(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				enginetest.Run(t, func(*testing.T) engine.Engine {
					return b.new(dir.Config{Shards: 4, SegmentSize: 8, ExpectedEntries: 4096})
				})
			})
		}
	}
}

// The property this engine is built on: a published directory is never modified,
// so a reader holding one reads exactly what it read when it took it, however
// many generations the writer has published since. Everything else here is an
// optimisation; if this fails the engine is not a copy-on-write engine at all.
//
// It runs under the race detector, where a writer mutating a segment a reader is
// walking is a data race and not merely a stale read.
func TestAnOldDirectoryKeepsReadingWhatItRead(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				const keys = 200

				// Small segments and one shard mean the writers below replace
				// segments constantly and resize the directory repeatedly, which is
				// what the held generation has to survive.
				e := b.new(dir.Config{Shards: 1, SegmentSize: 4})

				count := keys
				for i := 0; i < count; i++ {

					set(t, e, key(i), "original")

				}

				view := e.Snapshot()
				defer view.Release()
				wantLen := view.Len()

				var writers sync.WaitGroup
				stop := make(chan struct{})

				count2 := 2
				for w := 0; w < count2; w++ {
					w := w
					writers.Add(1)
					go func() {
						defer writers.Done()

						count3 := 200
						for round := 0; round < count3; round++ {

							count4 := keys
							for i := 0; i < count4;

							// Inserting keeps the directory growing, so the reader
							// is holding a generation of a shape the writer has
							// already left behind.
							i++ {

								set(t, e, key(i), "round-"+strconv.Itoa(round))

							}

							set(t, e, "extra-"+strconv.Itoa(w)+"-"+strconv.Itoa(round), "v")

						}

					}()

				}

				var readers sync.WaitGroup

				for remaining := 4; remaining > 0; remaining-- {
					readers.Add(1)
					go func() {
						defer readers.Done()
						for {
							select {
							case <-stop:
								return
							default:
								if !checkView(t, e, view, keys, wantLen) {
									return
								}
							}
						}
					}()

				}

				writers.Wait()
				close(stop)
				readers.Wait()

				checkView(t, e, view, keys, wantLen)
			})
		}
	}
}

// checkView reads the whole held generation once and reports whether it still
// says what it said. It takes no locks, because the generation is immutable and
// needing one would itself be the defect.
func checkView(t *testing.T, e *dir.Table, view engine.Snapshot, keys int, wantLen int64) bool {
	t.Helper()
	if got := view.Len(); got != wantLen {
		t.Errorf("the held generation now holds %d entries, want %d", got, wantLen)
		return false
	}

	count5 := keys
	for i := 0; i < count5; i++ {

		k := key(i)
		r, ok := view.Get(e.Hash(k), k, 0)
		if !ok || r.Val != "original" {
			t.Errorf("the held generation now reads %q found=%v for %q, want %q",
				r.Val, ok, k, "original")
			return false
		}

	}

	if _, ok := view.Get(e.Hash("extra-0-0"), "extra-0-0", 0); ok {
		t.Error("the held generation gained a key written after it was taken")
		return false
	}
	return true
}

// Growth redistributes every entry in a shard into a directory of twice the
// size. Losing or duplicating a key there would be invisible until the store was
// enumerated, so this checks the contents, the counters and the resize actually
// having happened.
func TestGrowthKeepsEveryEntry(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				const keys = 5000
				e := b.new(dir.Config{Shards: 2, SegmentSize: 4})

				var wantBytes int64

				count6 := keys
				for i := 0; i < count6; i++ {

					set(t, e, key(i), "value-"+strconv.Itoa(i))
					wantBytes += int64(len(key(i)) + len("value-"+strconv.Itoa(i)))

				}

				if e.Len() != keys {
					t.Errorf("Len = %d after %d insertions", e.Len(), keys)
				}
				if e.Bytes() != wantBytes {
					t.Errorf("Bytes = %d, want %d", e.Bytes(), wantBytes)
				}

				count7 := keys
				for i := 0; i < count7; i++ {

					k := key(i)
					r, ok := e.Get(e.Hash(k), k, 0)
					if !ok || r.Val != "value-"+strconv.Itoa(i) {
						t.Fatalf("%q reads %q found=%v after the directory grew", k, r.Val, ok)
					}

				}

				seen := 0
				e.Range(0, func(string, engine.Record) bool {
					seen++
					return true
				})
				if seen != keys {
					t.Errorf("Range visited %d entries, want %d", seen, keys)
				}

				stats := &iqkvs.Stats{}
				e.Stats(stats)
				if stats.Resizes == 0 {
					t.Error("no directory doubling was recorded, so this test did not exercise growth")
				}
				if stats.IndexBytes == 0 {
					t.Error("the directory reports no size, so its cost cannot be watched")
				}
			})
		}
	}
}

// Every write publishes a directory, and that is the cost of the design. A
// engine whose publication count did not track its writes would be doing
// something other than copy-on-write, and the bake-off compares this column
// directly against RM-B's.
func TestWritesPublishDirectories(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				e := b.new(dir.Config{Shards: 4, SegmentSize: 64})

				count8 := 10
				for i := 0; i < count8; i++ {

					set(t, e, key(i), "v")

				}

				stats := &iqkvs.Stats{}
				e.Stats(stats)
				if stats.Publications != 10 {
					t.Errorf("Publications = %d after ten writes", stats.Publications)
				}
				if stats.StructuralPublications != stats.Publications {
					t.Errorf("StructuralPublications = %d, Publications = %d; every write here is structural",
						stats.StructuralPublications, stats.Publications)
				}

				// Deleting a key that is not there changes nothing, so publishing a
				// generation for it would cost a directory clone and tell readers
				// nothing.
				del(t, e, "absent")
				e.Stats(stats)
				if stats.Publications != 10 {
					t.Errorf("Publications = %d after deleting an absent key", stats.Publications)
				}
			})
		}
	}
}

// Traits are what the descriptor is built from, so an inaccurate one is a lie
// told to every caller that probes the store rather than a cosmetic error.
func TestTraitsDescribeWhatIsActuallyTrue(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				e := b.new(dir.Config{Shards: 4, SegmentSize: 128})
				tr := e.Traits()

				if tr.Name == "" {
					t.Error("the table has no name for the descriptor")
				}
				if tr.Ordered {
					t.Error("Ordered is reported, but neither segment type keeps keys in bytewise order")
				}
				if !tr.Snapshot {
					t.Error("Snapshot is not reported, but the table implements Snapshotter")
				}
				if _, ok := any(e).(engine.Snapshotter); !ok {
					t.Error("the table does not implement Snapshotter")
				}
				if tr.RangeIsConsistent {
					t.Error("RangeIsConsistent is reported, but Range walks the shards one after another")
				}
				// Two per entry for the key and the value, plus what the
				// directory and the segment cost the collector, amortised over
				// what a segment actually holds. The exact figure is counted from
				// the types by TestGCPointersPerEntryIsCountedFromTheStructure,
				// which is inside the package; from out here the assertion worth
				// making is the one the old restatement of the formula could not
				// make, that a directory of segments costs the collector more per
				// entry than the two words the entry itself holds.
				if tr.GCPointersPerEntry <= 2 {
					t.Errorf("GCPointersPerEntry = %v, but the directory traces a reference per "+
						"segment on top of each entry's two words", tr.GCPointersPerEntry)
				}
				if tr.GCPointersPerEntry >= 2.5 {
					t.Errorf("GCPointersPerEntry = %v: at 128 entries a segment the per-segment "+
						"term should be small, so this is no longer amortised", tr.GCPointersPerEntry)
				}
				stats := &iqkvs.Stats{}
				e.Stats(stats)
				if stats.GCPointersPerEntry != tr.GCPointersPerEntry {
					t.Errorf("Stats reports %v pointers per entry and Traits reports %v",
						stats.GCPointersPerEntry, tr.GCPointersPerEntry)
				}
			})
		}
	}
}

// Clear must return the table to a usable, correctly sized state rather than
// leaving a directory as wide as the store ever grew, because a cleared store is
// usually about to be refilled and would otherwise clone that width per write.
func TestClearShrinksTheDirectory(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				e := b.new(dir.Config{Shards: 1, SegmentSize: 4})

				count9 := 2000
				for i := 0; i < count9; i++ {

					set(t, e, key(i), "v")

				}

				grown := &iqkvs.Stats{}
				e.Stats(grown)

				e.Clear()
				cleared := &iqkvs.Stats{}
				e.Stats(cleared)

				if cleared.IndexBytes >= grown.IndexBytes {
					t.Errorf("the directory is %d bytes after Clear and was %d before it",
						cleared.IndexBytes, grown.IndexBytes)
				}
				if e.Len() != 0 || e.Bytes() != 0 {
					t.Errorf("after Clear, Len=%d Bytes=%d", e.Len(), e.Bytes())
				}
				set(t, e, "after", "v")
				if _, ok := e.Get(e.Hash("after"), "after", 0); !ok {
					t.Error("the table is unusable after Clear")
				}
			})
		}
	}
}

// A sweep must rebuild only the segments that hold something expired, and must
// leave everything else exactly as it was, including entries that expire later.
func TestSweepLeavesLiveEntriesAlone(t *testing.T) {
	for _, b := range builders() {
		b := b
		{
			t.Run(b.name, func(t *testing.T) {
				const keys = 400
				e := b.new(dir.Config{Shards: 2, SegmentSize: 4})
				wantReclaimed := 0

				count10 := keys
				for i := 0; i < count10; i++ {

					exp := int64(0)
					switch i % 3 {
					case 1:
						exp = 1000
						wantReclaimed++
					case 2:
						exp = 5000
					}
					setExp(t, e, key(i), "v", exp)

				}

				var reclaimed int
				var next int64

				count11 := e.Shards()
				for i := 0; i < count11; i++ {

					n, hint := e.SweepShard(i, 2000, 1000, nil)
					reclaimed += n
					if hint != 0 && (next == 0 || hint < next) {
						next = hint
					}

				}

				if reclaimed != wantReclaimed {
					t.Errorf("the sweep reclaimed %d entries, want %d", reclaimed, wantReclaimed)
				}
				if next != 5000 {
					t.Errorf("the sweep reports the next expiry as %d, want 5000", next)
				}

				count12 := keys
				for i := 0; i < count12; i++ {

					k := key(i)
					_, ok := e.Get(e.Hash(k), k, 2000)
					if want := i%3 != 1; ok != want {
						t.Fatalf("%q found=%v after the sweep, want %v", k, ok, want)
					}

				}

			})
		}
	}
}

func key(i int) string { return "key-" + strconv.Itoa(i) }

func set(t *testing.T, e *dir.Table, k, v string) {
	t.Helper()
	setExp(t, e, k, v, 0)
}

func setExp(t *testing.T, e *dir.Table, k, v string, exp int64) {
	t.Helper()
	_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: v, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", k, err)
	}
}

func del(t *testing.T, e *dir.Table, k string) {
	t.Helper()
	_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", k, err)
	}
}
