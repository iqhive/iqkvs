package dir_test

import (
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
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
		t.Run(b.name, func(t *testing.T) {
			enginetest.Run(t, func(*testing.T) engine.Engine {
				return b.new(dir.Config{Shards: 4})
			})
		})
	}
}

// One shard and one entry per segment is the worst case for both costs this
// design trades: every write clones the directory, and the directory doubles
// constantly. It is also the configuration in which an ordering or accounting
// bug has nowhere to hide, because almost every write resizes.
func TestTinySegments(t *testing.T) {
	for _, b := range builders() {
		t.Run(b.name, func(t *testing.T) {
			enginetest.Run(t, func(*testing.T) engine.Engine {
				return b.new(dir.Config{Shards: 1, SegmentSize: 1})
			})
		})
	}
}

// A directory sized up front must behave exactly as one that grew into the same
// shape, or the store's contents would depend on a capacity hint.
func TestPresizedDirectory(t *testing.T) {
	for _, b := range builders() {
		t.Run(b.name, func(t *testing.T) {
			enginetest.Run(t, func(*testing.T) engine.Engine {
				return b.new(dir.Config{Shards: 4, SegmentSize: 8, ExpectedEntries: 4096})
			})
		})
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
		t.Run(b.name, func(t *testing.T) {
			const keys = 200

			// Small segments and one shard mean the writers below replace
			// segments constantly and resize the directory repeatedly, which is
			// what the held generation has to survive.
			e := b.new(dir.Config{Shards: 1, SegmentSize: 4})
			for i := range keys {
				set(t, e, key(i), "original")
			}

			view := e.Snapshot()
			defer view.Release()
			wantLen := view.Len()

			var writers sync.WaitGroup
			stop := make(chan struct{})
			for w := range 2 {
				writers.Go(func() {
					for round := range 200 {
						for i := range keys {
							set(t, e, key(i), "round-"+strconv.Itoa(round))
						}
						// Inserting keeps the directory growing, so the reader
						// is holding a generation of a shape the writer has
						// already left behind.
						set(t, e, "extra-"+strconv.Itoa(w)+"-"+strconv.Itoa(round), "v")
					}
				})
			}

			var readers sync.WaitGroup
			for range 4 {
				readers.Go(func() {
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
				})
			}

			writers.Wait()
			close(stop)
			readers.Wait()

			checkView(t, e, view, keys, wantLen)
		})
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
	for i := range keys {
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
		t.Run(b.name, func(t *testing.T) {
			const keys = 5000
			e := b.new(dir.Config{Shards: 2, SegmentSize: 4})

			var wantKeys, wantValues int64
			for i := range keys {
				set(t, e, key(i), "value-"+strconv.Itoa(i))
				wantKeys += int64(len(key(i)))
				wantValues += int64(len("value-" + strconv.Itoa(i)))
			}

			if e.Len() != keys {
				t.Errorf("Len = %d after %d insertions", e.Len(), keys)
			}
			// Both halves, because a widening copies the generation's totals
			// across and a widening that carried one of them and not the other
			// would be invisible in the sum.
			if gotKeys, gotValues := e.Bytes(); gotKeys != wantKeys || gotValues != wantValues {
				t.Errorf("the table reports %d bytes of keys and %d of values, want %d and %d",
					gotKeys, gotValues, wantKeys, wantValues)
			}
			for i := range keys {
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

// Every write publishes a directory, and that is the cost of the design. A
// engine whose publication count did not track its writes would be doing
// something other than copy-on-write, and the bake-off compares this column
// directly against RM-B's.
func TestWritesPublishDirectories(t *testing.T) {
	for _, b := range builders() {
		t.Run(b.name, func(t *testing.T) {
			e := b.new(dir.Config{Shards: 4, SegmentSize: 64})
			for i := range 10 {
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

// Traits are what the descriptor is built from, so an inaccurate one is a lie
// told to every caller that probes the store rather than a cosmetic error.
func TestTraitsDescribeWhatIsActuallyTrue(t *testing.T) {
	for _, b := range builders() {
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

// Clear must return the table to a usable, correctly sized state rather than
// leaving a directory as wide as the store ever grew, because a cleared store is
// usually about to be refilled and would otherwise clone that width per write.
func TestClearShrinksTheDirectory(t *testing.T) {
	for _, b := range builders() {
		t.Run(b.name, func(t *testing.T) {
			e := b.new(dir.Config{Shards: 1, SegmentSize: 4})
			for i := range 2000 {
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
			if keys, values := e.Bytes(); e.Len() != 0 || keys != 0 || values != 0 {
				t.Errorf("after Clear, Len=%d and %d bytes of keys and %d of values",
					e.Len(), keys, values)
			}
			set(t, e, "after", "v")
			if _, ok := e.Get(e.Hash("after"), "after", 0); !ok {
				t.Error("the table is unusable after Clear")
			}
		})
	}
}

// A sweep must rebuild only the segments that hold something expired, and must
// leave everything else exactly as it was, including entries that expire later.
func TestSweepLeavesLiveEntriesAlone(t *testing.T) {
	for _, b := range builders() {
		t.Run(b.name, func(t *testing.T) {
			const keys = 400
			e := b.new(dir.Config{Shards: 2, SegmentSize: 4})
			wantReclaimed := 0
			for i := range keys {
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
			for i := range e.Shards() {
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
			for i := range keys {
				k := key(i)
				_, ok := e.Get(e.Hash(k), k, 2000)
				if want := i%3 != 1; ok != want {
					t.Fatalf("%q found=%v after the sweep, want %v", k, ok, want)
				}
			}
		})
	}
}

func key(i int) string { return "key-" + strconv.Itoa(i) }

func set(t *testing.T, e *dir.Table, k, v string) {
	t.Helper()
	setExp(t, e, k, v, 0)
}

func setExp(t *testing.T, e *dir.Table, k, v string, exp int64) {
	t.Helper()
	_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: v, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", k, err)
	}
}

func del(t *testing.T, e *dir.Table, k string) {
	t.Helper()
	_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", k, err)
	}
}

// sweepSizes are the segment occupancies criterion 5 sweeps, and the ones
// that divide nothing.
//
// The sweep itself is {128, 256, 512, 1024, 4096}. The other three are here
// because every size in that sweep is a power of two, and a directory is a
// power-of-two number of power-of-two segments, so a defect in the growth
// arithmetic could hide behind the divisibility rather than be caught by it.
// Seven, a hundred and a thousand divide nothing the directory ever counts in.
func sweepSizes() []int { return []int{7, 100, 128, 256, 512, 1000, 1024, 4096} }

// countingHasher counts the hashes a table computes.
//
// It is the only way from outside this package to see the work a widening does.
// A widening hashes every key in the shard again, because neither segment type
// hands back the hashes it stored, and the tests below are about exactly that
// work: when it happens, how much of it there is, and which write pays for it.
// The counter is atomic because a table may hash from more than one goroutine,
// not because these tests do.
type countingHasher struct {
	inner  ihash.Hasher
	hashes *atomic.Int64
}

func newCountingHasher() countingHasher {
	return countingHasher{inner: ihash.NewMaphash(), hashes: new(atomic.Int64)}
}

func (c countingHasher) String(s string) uint64 {
	c.hashes.Add(1)
	return c.inner.String(s)
}

func (c countingHasher) Bytes(b []byte) uint64 {
	c.hashes.Add(1)
	return c.inner.Bytes(b)
}

// count returns the hashes computed so far, by the table and by the caller
// asking it for a key's hash alike.
func (c countingHasher) count() int64 { return c.hashes.Load() }

// The occupancy is the whole of criterion 5: it is what decides when the
// directory widens, and a table that widened on some other schedule would be
// answering the sweep with a segment size nobody configured. So this states the
// schedule in terms of the knob rather than in terms of the arithmetic that
// implements it, through [wideningAt], and it does so at every occupancy the
// sweep names and at occupancies that divide nothing.
//
// It drives the first two widenings and no more, because the third costs the
// shard laid out again at every occupancy in the sweep and establishes at the
// large ones exactly what it establishes at the small ones.
// [TestADirectoryWideningRehashesTheWholeShard] is where the schedule is driven
// past the third, which is the first widening at which one per doubling and one
// per multiple of the occupancy disagree, so the two tests are not
// interchangeable and this one is not the one that pins the doubling.
//
// Each write's hash count says which write widened, because a widening is the
// only thing here that hashes a key the caller did not just hand it.
func TestTheConfiguredOccupancyDecidesWhenTheDirectoryWidens(t *testing.T) {
	for _, size := range sweepSizes() {
		for _, b := range builders() {
			t.Run(b.name+"/"+strconv.Itoa(size), func(t *testing.T) {
				hasher := newCountingHasher()
				// One shard, so that every key lands in the one directory whose
				// widening is being watched.
				e := b.new(dir.Config{Shards: 1, SegmentSize: size, Hasher: hasher})

				var widenedAt []int
				n := wideningAt(2, size)
				for i := range n {
					before := hasher.count()
					set(t, e, key(i), "v")
					// One hash is the caller asking for the key's own hash; any
					// more is the shard being laid out again.
					if hasher.count()-before > 1 {
						widenedAt = append(widenedAt, i+1)
					}
				}

				want := []int{wideningAt(1, size), wideningAt(2, size)}
				if !slices.Equal(widenedAt, want) {
					t.Errorf("the directory widened when the shard reached %v entries, and an "+
						"occupancy of %d says it should widen at %v", widenedAt, size, want)
				}

				stats := &iqkvs.Stats{}
				e.Stats(stats)
				if stats.Resizes != uint64(len(widenedAt)) {
					t.Errorf("Resizes reports %d widenings and %d writes rehashed the shard",
						stats.Resizes, len(widenedAt))
				}
				if e.Len() != int64(n) {
					t.Errorf("the table holds %d entries after %d insertions", e.Len(), n)
				}
				for i := range n {
					k := key(i)
					if _, ok := e.Get(e.Hash(k), k, 0); !ok {
						t.Fatalf("%q is missing after the directory widened twice at an "+
							"occupancy of %d", k, size)
					}
				}
			})
		}
	}
}

// An atomic batch applies every one of its keys into one generation and
// publishes it once, so it can take a shard past the occupancy by many doublings
// at once, where a single write, and a plain batch, which is a loop over the
// single-key path, can only ever take it past by one. Widening by one
// doubling per publication therefore left a batched store keeping many times the
// occupancy it was configured to keep: after eight thousand keys in one atomic
// batch at an occupancy of a hundred and twenty-eight, the shard held two
// segments of four thousand. Every subsequent write copied one of those, which
// is the whole-shard copy this engine exists to avoid, and each of the next
// several writes rehashed the shard to pay off one doubling of the arrears.
//
// This is the property stated as its consequence, because the consequence is
// what a caller feels: however the entries arrived, the writes that follow do
// not rehash the shard. It runs the three routes an entry can arrive by, since
// the defect was in none of the code the single-key route runs.
func TestABatchWidensTheDirectoryAsFarAsItsKeysNeed(t *testing.T) {
	// Enough keys that a single doubling is nowhere near enough, and short of
	// the next boundary so that the writes which follow have room.
	const (
		size = 128
		n    = 8000
		more = 32
	)

	routes := []struct {
		name  string
		write func(*testing.T, *dir.Table, []string)
	}{
		{"single writes", func(t *testing.T, e *dir.Table, keys []string) {
			for _, k := range keys {
				set(t, e, k, "v")
			}
		}},
		{"a plain batch", func(t *testing.T, e *dir.Table, keys []string) {
			writeMany(t, e, keys, false)
		}},
		{"an atomic batch", func(t *testing.T, e *dir.Table, keys []string) {
			writeMany(t, e, keys, true)
		}},
	}

	for _, b := range builders() {
		for _, route := range routes {
			t.Run(b.name+"/"+route.name, func(t *testing.T) {
				hasher := newCountingHasher()
				e := b.new(dir.Config{Shards: 1, SegmentSize: size, Hasher: hasher})

				keys := make([]string, n)
				for i := range keys {
					keys[i] = key(i)
				}
				route.write(t, e, keys)
				// Taken before the entries are read back, because a read hashes its
				// key too and this is a count of what the writes cost.
				written := hasher.count()

				// Every entry survived being placed again, which for a widening
				// that covers several doublings at once means every entry
				// reached a segment chosen by the final mask and not an
				// intermediate one.
				if e.Len() != n {
					t.Errorf("the table holds %d entries after %d were written by %s",
						e.Len(), n, route.name)
				}
				for _, k := range keys {
					if _, ok := e.Get(e.Hash(k), k, 0); !ok {
						t.Fatalf("%q is missing after %d entries arrived by %s", k, n, route.name)
					}
				}

				// The widenings hashed each entry once each time the shard was
				// laid out again, and the layouts are geometric, so the total is
				// about the shard's size. A doubling per publication would make
				// it six times that.
				rehashed := written - n
				if rehashed > 2*n {
					t.Errorf("writing %d entries by %s rehashed %d keys; laying the shard out "+
						"once per widening comes to about %d, and once per doubling to six times it",
						n, route.name, rehashed, n)
				}

				stats := &iqkvs.Stats{}
				e.Stats(stats)
				widenings, at := stats.Resizes, hasher.count()
				for i := range more {
					set(t, e, key(n+i), "v")
				}
				e.Stats(stats)
				if got := hasher.count() - at; got != more {
					t.Errorf("the %d writes after %d entries arrived by %s hashed %d keys rather "+
						"than one each: the directory was left too narrow for what it holds and "+
						"they are paying for it", more, n, route.name, got)
				}
				if stats.Resizes != widenings {
					t.Errorf("the %d writes after %d entries arrived by %s widened the directory "+
						"%d more times", more, n, route.name, stats.Resizes-widenings)
				}
			})
		}
	}
}

// The tail this engine has and RM-B does not. A widening lays the shard out
// again and rehashes every key in it, because neither segment type hands back
// the hashes it stored, so one write in every power of two costs the shard
// rather than the segment.
//
// The size of the tail is what moves with the knob and the existence of it is
// what does not, so it is measured at a small occupancy and at the largest one
// the sweep names. At an occupancy of a hundred and twenty-eight the widening
// write rehashes a hundred and twenty-nine keys; at four thousand and ninety-six
// it rehashes four thousand and ninety-seven, in one write, under the shard's
// lock. That is a structural ratio and not a measured one: it is the occupancy,
// because the shard reaches the occupancy before its first widening by
// definition. What it costs in seconds is for the B-RM suites to say.
//
// The small ends drive successive widenings as well, because the package
// documentation says the tail arrives less often and carries more each time,
// and each time is a claim about successive widenings in one table that a
// single widening cannot show. It is also where the schedule itself is pinned:
// the first two widenings of a shard fall at the occupancy and at twice it,
// which is where one per doubling and one per multiple of the occupancy agree,
// so an arm that stops at two certifies neither of them. The third is where they
// part company, and the smallest occupancy in the sweep reaches a fourth in
// fifty-seven writes. The large end drives one, because a second widening there
// means writing and copying a shard of that occupancy again, which is time this
// suite spends on a shape the small ends have already shown. So the arms differ
// in how far they run, and each is named rather than inferred.
//
// The first arm is the store a caller who configures nothing gets. The schedule
// is the same arithmetic at every occupancy, but a schedule pinned only at the
// occupancies a bake-off sweeps is pinned nowhere a caller who never read the
// sweep will be, and [dir.DefaultSegmentSize] is not one of the sweep's sizes.
func TestADirectoryWideningRehashesTheWholeShard(t *testing.T) {
	ends := []struct {
		// name says which arm this is, because the configured occupancy and the
		// occupancy it selects are two numbers and the default arm sets neither
		// of them by hand.
		name string
		// configured is what the Config carries. Zero is what a caller who sets
		// nothing passes, and size is the occupancy that number selects, which
		// is what the schedule is stated in terms of.
		configured int
		size       int
		// widenings is how many this arm drives, and therefore how far it
		// writes. Where each of them falls is [wideningAt] and not a rule
		// restated here, so that an arm cannot encode a schedule of its own and
		// agree with the engine by coincidence at the point it happens to stop.
		widenings int
	}{
		{"default", 0, dir.DefaultSegmentSize, 3},
		{"7", 7, 7, 4},
		{"128", 128, 128, 3},
		{"4096", 4096, 4096, 1},
	}
	first := make(map[int]int64, len(ends))

	for _, end := range ends {
		for _, b := range builders() {
			t.Run(b.name+"/"+end.name, func(t *testing.T) {
				hasher := newCountingHasher()
				e := b.new(dir.Config{Shards: 1, SegmentSize: end.configured, Hasher: hasher})

				var seen []widening
				n := wideningAt(end.widenings, end.size)
				for i := range n {
					before := hasher.count()
					set(t, e, key(i), "v")
					// The write's own hash of its key is not the shard being
					// laid out again.
					if cost := hasher.count() - before - 1; cost > 0 {
						seen = append(seen, widening{at: i + 1, cost: cost})
					}
				}

				if len(seen) != end.widenings {
					t.Fatalf("%d writes at an occupancy of %d widened the directory %d times, "+
						"and widening %d of that occupancy is write %d",
						n, end.size, len(seen), end.widenings, n)
				}
				for i, w := range seen {
					if want := wideningAt(i+1, end.size); w.at != want {
						t.Errorf("widening %d fell on write %d, and at an occupancy of %d "+
							"widening %d is write %d", i+1, w.at, end.size, i+1, want)
					}
					if w.cost != int64(w.at) {
						t.Errorf("the widening on write %d rehashed %d keys and the shard "+
							"held %d: a widening lays out every entry in the shard, so these are "+
							"the same number", w.at, w.cost, w.at)
					}
					// Each widening carries the shard that has doubled since the
					// last, less the one write that paid for the last: that is
					// the schedule, so it is an equality and not a comparison.
					// A widening that arrived on some other schedule and still
					// laid out everything it found would satisfy a comparison.
					if i > 0 {
						if want := 2*seen[i-1].cost - 1; w.cost != want {
							t.Errorf("widening %d rehashed %d keys and the one before it rehashed %d, "+
								"and a shard that doubles between widenings makes the second of "+
								"those %d", i+1, w.cost, seen[i-1].cost, want)
						}
					}
				}

				stats := &iqkvs.Stats{}
				e.Stats(stats)
				if stats.Resizes != uint64(end.widenings) {
					t.Errorf("Resizes reports %d widenings after the shard passed its occupancy "+
						"%d times", stats.Resizes, end.widenings)
				}
				first[end.size] = seen[0].cost
			})
		}
	}

	// And the point of measuring the two occupancies: the tail does not shrink
	// as the occupancy grows, it grows with it. A caller choosing the large end
	// of the sweep to make the directory small is choosing a longer stall on the
	// write that widens it.
	if first[4096] <= first[128] {
		t.Errorf("the first widening rehashed %d keys at an occupancy of 4096 and %d at 128, "+
			"but a shard reaches its occupancy before it widens, so the larger occupancy has "+
			"the larger tail", first[4096], first[128])
	}
}

// A batch is one generation only when it is atomic, and the widening follows
// from that rather than from the word batch.
//
// An atomic batch decides every key under the shard locks and publishes one
// generation, so the directory is grown once, to the size the whole batch needs.
// A plain batch is a loop over the single-key path, so it publishes once per key
// and grows the way those keys grow written one at a time, which is once per
// doubling. The directory's own documentation said the first of those about
// batches in general, and this is the arm that would have caught it.
//
// The counts come from the arithmetic rather than from a number typed here: the
// plain batch pays for every doubling between the shard's first segment and the
// segments its keys need, and the atomic one pays for one widening that covers
// all of them.
//
// One shard, so that every key lands in the directory whose widenings are being
// counted, and an occupancy small enough that a batch a test can afford outgrows
// the shard several times over.
func TestOnlyAnAtomicBatchWidensOnceForAllOfItsKeys(t *testing.T) {
	const (
		keys    = 200
		segSize = 7
	)
	for _, b := range builders() {
		for _, arm := range []struct {
			name    string
			atomic  bool
			widened uint64
		}{
			{"plain", false, doublingsFor(keys, segSize)},
			{"atomic", true, 1},
		} {
			t.Run(b.name+"/"+arm.name, func(t *testing.T) {
				e := b.new(dir.Config{Shards: 1, SegmentSize: segSize})
				ks := make([]string, keys)
				hs := make([]uint64, keys)
				for i := range ks {
					ks[i] = key(i)
					hs[i] = e.Hash(ks[i])
				}

				_, err := e.UpdateMany(hs, ks, 0,
					func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: "v"}, engine.ActionSet, nil
					}, arm.atomic)
				if err != nil {
					t.Fatalf("applying the batch: %v", err)
				}

				stats := &iqkvs.Stats{}
				e.Stats(stats)
				if stats.Resizes != arm.widened {
					t.Errorf("a %s batch of %d keys at an occupancy of %d widened the shard %d times, want %d",
						arm.name, keys, segSize, stats.Resizes, arm.widened)
				}
				// The widening count means nothing unless the batch landed, and
				// a batch that stored nothing widens nothing.
				if e.Len() != keys {
					t.Fatalf("the table holds %d entries after a batch of %d", e.Len(), keys)
				}
				for i := range ks {
					if _, ok := e.Get(hs[i], ks[i], 0); !ok {
						t.Fatalf("%q is missing after a %s batch", ks[i], arm.name)
					}
				}
			})
		}
	}
}

// doublingsFor returns how many times a shard that starts with one segment
// doubles on its way to holding n entries at the given occupancy.
//
// It is the growth schedule again, counted rather than looked up, so that this
// test and [wideningAt] cannot hold two different beliefs about it.
func doublingsFor(n, size int) uint64 {
	var d uint64
	for segs := 1; n > segs*size; segs *= 2 {
		d++
	}
	return d
}

// The directory widens on what the shard holds, and not on what a walk of it
// would visit.
//
// An entry whose deadline has passed and which no sweep has reached is absent to
// every operation and is still occupying its slot. The slot is what the
// directory is sized against, so such an entry brings the next widening on
// exactly as a live one does. This is the distinction stated in a capacity
// calculation rather than in a result: a caller sizing a store against what a
// walk returns has sized it against the wrong number.
//
// The live arm is the control. Without it the expired arm would say that a shard
// widens somewhere, and the claim is that it widens on the same schedule as a
// shard whose entries are all visible, which only a comparison can hold. The
// schedule itself comes from [wideningAt] rather than from numbers typed here.
//
// One shard, so that every key lands in the directory being watched, and an
// occupancy small enough to reach the third widening, which is the first one at
// which the schedule stops looking like one per multiple of the occupancy.
func TestTheDirectoryWidensOnWhatTheShardHoldsAndNotOnWhatAWalkSees(t *testing.T) {
	const (
		segSize   = 7
		widenings = 3
	)
	// Far enough past the third widening to prove no fourth arrives early.
	entries := wideningAt(widenings, segSize) + 1
	now := int64(time.Hour)
	longAgo := now - int64(time.Minute)

	for _, b := range builders() {
		for _, arm := range []struct {
			name string
			exp  int64
			// visible is what a walk of the finished shard must return.
			visible int
		}{
			{"live", 0, entries},
			{"expired", longAgo, 0},
		} {
			t.Run(b.name+"/"+arm.name, func(t *testing.T) {
				e := b.new(dir.Config{Shards: 1, SegmentSize: segSize})

				var widenedAt []int
				var seen uint64
				for i := range entries {
					k := key(i)
					_, err := e.Update(e.Hash(k), k, now,
						func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
							return engine.Record{Val: "v", Exp: arm.exp}, engine.ActionSet, nil
						})
					if err != nil {
						t.Fatalf("writing %q: %v", k, err)
					}
					stats := &iqkvs.Stats{}
					e.Stats(stats)
					if stats.Resizes != seen {
						widenedAt = append(widenedAt, i+1)
						seen = stats.Resizes
					}
				}

				want := make([]int, widenings)
				for i := range want {
					want[i] = wideningAt(i+1, segSize)
				}
				if !slices.Equal(widenedAt, want) {
					t.Errorf("a shard of %s entries widened on writes %v, and an occupancy of %d says %v",
						arm.name, widenedAt, segSize, want)
				}

				// What the arms disagree about, and the whole reason the
				// schedules above have to agree: one of these shards is empty
				// as far as every operation is concerned.
				visited := 0
				e.Range(now, func(string, engine.Record) bool { visited++; return true })
				if visited != arm.visible {
					t.Errorf("a walk of a shard of %s entries visited %d of them, want %d",
						arm.name, visited, arm.visible)
				}
				if e.Len() != int64(entries) {
					t.Errorf("the shard holds %d slots after %d writes, and Len counts what is there",
						e.Len(), entries)
				}
			})
		}
	}
}

// widening is one directory widening as the counting hasher sees it: the write
// that paid for it and the keys it laid out again.
type widening struct {
	at   int
	cost int64
}

// wideningAt returns the write that pays for the nth widening of a shard that
// starts with one segment, counting n from one.
//
// It is the growth schedule stated once, so that a test asserting where a
// widening falls and a test deciding how far to write cannot hold two different
// beliefs about it. The directory widens on the write that takes a shard past
// its segment count times the occupancy and doubles the segment count to do it,
// so the threshold doubles with every widening: the occupancy, then twice it,
// then four times it. A rule of one widening per multiple of the occupancy
// agrees with this for the first two and disagrees from the third onwards, which
// is why an arm that means to pin the schedule has to reach the third.
func wideningAt(n, size int) int { return (1<<(n-1))*size + 1 }

// Correctness has to hold at every occupancy the sweep names and at occupancies
// that divide nothing, because the directory's own sizes are all powers of two
// and a fault in the growth arithmetic could hide behind that.
//
// There are two arms and they establish different things. The distinction is
// written down because the name of this test is what a reader takes for the
// sweep's coverage, and half of it is not what they would assume.
//
// The contract arm runs the whole engine contract at each occupancy, rather
// than a property chosen here, so that a size which broke deletion, expiry,
// batching or ranging fails on the assertion that names what broke. What it
// does not establish is growth. The contract builds a fresh table per case, and
// no case of it writes as many keys as the occupancies here keep, bar the
// smallest. At that one the directory does widen, in the handful of cases long
// enough to make it happen, and not one of those asks for a key by its own hash
// afterwards: they count entries, they check that keys are absent, or they
// tolerate a miss. So every mutation of the growth path a reader applied to
// this file, including one that laid a widened directory out with the mask it
// had before, left this arm passing.
//
// The presized case belongs to that arm as well, because ExpectedEntries and
// SegmentSize are the two things that decide the shape of the directory a store
// starts with and they meet nowhere else.
//
// The widening arm is the gap, and it is where a claim about an occupancy's
// correctness is actually earned: see [checkAWidening]. The two tests above
// widen a shard at two occupancies each and watch what the widening costs; this
// widens one at every occupancy in the sweep, by both of the routes a widening
// arrives by, and asks what the table holds afterwards. It is what makes a
// misplacement fail: a widening that laid the directory out with the mask it had
// before fails it at the first lookup by hash, on the single-key route and on
// the batch route alike, and the contract arm sat through the same mutation
// without a word.
//
// What it does not reach is the shape of what a widening allocated, because
// that is not visible from out here. A directory that allocates the segments its
// entries need and addresses one doubling of them holds every key, answers every
// read, widens on the same schedule and reports the same occupancy, so every
// assertion in this file passes while a write clones a segment holding many
// times the configured occupancy. That one is asserted from inside the package,
// where the mask and the segments can be counted, by
// TestAWideningAddressesEverySegmentItAllocates.
func TestEveryOccupancyInTheSweepIsCorrect(t *testing.T) {
	for _, size := range append(sweepSizes(), 4097) {
		for _, b := range builders() {
			t.Run("the contract/"+b.name+"/"+strconv.Itoa(size), func(t *testing.T) {
				enginetest.Run(t, func(*testing.T) engine.Engine {
					return b.new(dir.Config{Shards: 1, SegmentSize: size})
				})
			})
			t.Run("the contract/"+b.name+"/presized/"+strconv.Itoa(size), func(t *testing.T) {
				enginetest.Run(t, func(*testing.T) engine.Engine {
					return b.new(dir.Config{Shards: 4, SegmentSize: size, ExpectedEntries: 4096})
				})
			})
			t.Run("a widening/"+b.name+"/"+strconv.Itoa(size), func(t *testing.T) {
				checkAWidening(t, b, size)
			})
		}
	}
}

// checkAWidening takes one shard past its occupancy by each of the two routes a
// directory here widens by, and asks what the table holds after each.
//
// One shard, because a widening is a shard's own event and spreading the keys
// over several would divide them by the shard count and leave every shard
// inside its occupancy, which is the shape that let the arm above miss all of
// this.
//
// What it asks after each widening is a lookup by the key's own hash, and then
// a delete and a sweep, which are the writes that have to find an entry where
// its hash says it is. A widening that placed entries by any mask but the new
// one leaves them in the directory, so Len and Range still count them and a
// walk still yields them: only asking for a key by its hash can tell.
//
// The bulk of the keys arrive by an atomic batch rather than a key at a time,
// which is what keeps the top of the sweep affordable: such a batch applies its
// keys into one generation and publishes once, where writing them one by one
// clones a segment per write. The routes an entry can arrive by are covered
// against each other in TestABatchWidensTheDirectoryAsFarAsItsKeysNeed; here a
// batch is transport, and the two writes that matter are single ones.
func checkAWidening(t *testing.T, b builder, size int) {
	t.Helper()
	e := b.new(dir.Config{Shards: 1, SegmentSize: size})
	stats := &iqkvs.Stats{}
	widenings := func() uint64 {
		e.Stats(stats)
		return stats.Resizes
	}

	// A shard reaches its occupancy before it widens, so this is the fullest a
	// directory of one segment ever gets.
	filled := make([]string, size)
	for i := range filled {
		filled[i] = key(i)
	}
	writeMany(t, e, filled, true)
	if got := widenings(); got != 0 {
		t.Fatalf("the directory widened %d times while the shard was filled to the occupancy of "+
			"%d it is configured to keep, which it reaches before it widens", got, size)
	}

	// The single-key route, which can only ever be one doubling behind.
	set(t, e, key(size), "v")
	if got := widenings(); got != 1 {
		t.Fatalf("the write that took the shard past an occupancy of %d widened the directory %d "+
			"times, and one write past the occupancy is one doubling", size, got)
	}
	requireEveryKey(t, e, size+1, "the write that took the shard past its occupancy")

	// The batch route, which arrives several doublings past the occupancy in
	// one publication.
	batched := make([]string, 3*size)
	for i := range batched {
		batched[i] = key(size + 1 + i)
	}
	writeMany(t, e, batched, true)
	if got := widenings(); got != 2 {
		t.Fatalf("the directory has widened %d times after a batch took the shard several "+
			"doublings past an occupancy of %d, and a widening is one however many doublings it "+
			"covers", got, size)
	}
	n := 4*size + 1
	requireEveryKey(t, e, n, "a batch that covered several doublings at once")

	// The write after the batch, which is what a directory left in arrears
	// makes pay: widening a doubling at a time would leave this one still
	// short, so it would widen again and rehash the shard to do it.
	set(t, e, key(n), "v")
	n++
	if got := widenings(); got != 2 {
		t.Fatalf("the write after the batch widened the directory again, %d in all, so the batch "+
			"left it narrower than the keys it had already taken", got)
	}
	requireEveryKey(t, e, n, "the write after the batch")

	// A share of the keys given an expiry and the shard swept, then another
	// share deleted. They are taken at a stride rather than by a fraction
	// because each of these is a write of its own and the point is which
	// segments they land in, not how many there are: at the top of the sweep a
	// third of the keys would be a segment cloned apiece, for a property that a
	// handful spread across the directory settles.
	stride := max(3, n/64)
	expired, deleted := 0, 0
	for i := 0; i < n; i += stride {
		setExp(t, e, key(i), "v", 1000)
		expired++
	}
	reclaimed, _ := e.SweepShard(0, 2000, n, nil)
	if reclaimed != expired {
		t.Errorf("the sweep reclaimed %d of the %d expired entries in a directory that has widened "+
			"past an occupancy of %d", reclaimed, expired, size)
	}
	for i := 1; i < n; i += stride {
		del(t, e, key(i))
		deleted++
	}

	live := n - expired - deleted
	if got := e.Len(); got != int64(live) {
		t.Errorf("the table holds %d entries after %d of %d were swept and %d deleted",
			got, expired, n, deleted)
	}
	seen := 0
	e.Range(2000, func(string, engine.Record) bool {
		seen++
		return true
	})
	if seen != live {
		t.Errorf("Range visited %d entries in a widened directory holding %d", seen, live)
	}
	for i := range n {
		k := key(i)
		_, ok := e.Get(e.Hash(k), k, 2000)
		want := i%stride != 0 && i%stride != 1
		if ok != want {
			t.Fatalf("%q found=%v after the sweep and the deletions, want %v", k, ok, want)
		}
	}
}

// requireEveryKey checks that every key written so far is where its own hash
// says it is, and that the table counts them all.
//
// Both halves are needed and neither implies the other: a widening that lost an
// entry changes the count, and one that misplaced an entry does not.
func requireEveryKey(t *testing.T, e *dir.Table, n int, after string) {
	t.Helper()
	for i := range n {
		k := key(i)
		if _, ok := e.Get(e.Hash(k), k, 0); !ok {
			t.Fatalf("%q is missing after %s", k, after)
		}
	}
	if got := e.Len(); got != int64(n) {
		t.Fatalf("the table holds %d entries and %d keys were written, after %s", got, n, after)
	}
}

// SegmentSize says when the directory widens. It does not say how much room to
// allocate, and a table that read it as a capacity hint allocated a full segment
// per shard before it held a single entry: at the top of the range the memory
// package accepts, sixty-four shards came to a third of a gibibyte of empty
// table. Worse than the memory, a write clones the segment it touches, so every
// write in such a store's early life cloned that emptiness too, which is a cost
// on the path this knob exists to make cheaper. ExpectedEntries is the field
// that asks for room in advance, and it is the one this table sizes from.
//
// The swiss candidate can be held to this exactly, because its control groups
// are in Stats.IndexBytes. The map candidate cannot: a Go map does not say what
// its buckets cost, which is why mapSeg.indexBytes reports nothing, so its arm
// is measured from what the runtime counts as allocated, the way the segment's
// collector cost is.
func TestALargeOccupancyDoesNotAllocateUntilTheEntriesArrive(t *testing.T) {
	const (
		shards = 64
		small  = 128
		large  = 4096
	)

	empty := &iqkvs.Stats{}
	dir.NewSwiss(dir.Config{Shards: shards, SegmentSize: large}).Stats(empty)
	modest := &iqkvs.Stats{}
	dir.NewSwiss(dir.Config{Shards: shards, SegmentSize: small}).Stats(modest)
	if empty.IndexBytes != modest.IndexBytes {
		t.Errorf("an empty table configured for an occupancy of %d reports %d index bytes and "+
			"one configured for %d reports %d: the occupancy is being read as a capacity",
			large, empty.IndexBytes, small, modest.IndexBytes)
	}

	for _, b := range builders() {
		t.Run(b.name, func(t *testing.T) {
			at := func(size int) uint64 {
				return heapBytes(func() any {
					return b.new(dir.Config{Shards: shards, SegmentSize: size})
				})
			}
			// Twice, rather than equal, as headroom only. heapBytes counts
			// bytes allocated, which a collection cannot pull down, and keeps
			// the least of eight runs, so it is what construction alone
			// allocates as long as one of those runs had nothing else
			// allocating beside it; today the two sides come out byte for
			// byte equal. The count is of the whole process, though, and a
			// check for equality would fail on the rare run in which
			// something else allocated during all eight. The behaviour this
			// rejects was thirty times, and the behaviour it accepts is the
			// same table.
			grown, modest := at(large), at(small)
			if grown > 2*modest {
				t.Errorf("an empty table configured for an occupancy of %d allocates %d bytes "+
					"and one configured for %d allocates %d", large, grown, small, modest)
			}
			t.Logf("occupancy %d allocates %d bytes, occupancy %d allocates %d", large, grown, small, modest)
		})
	}
}

// heapBytes returns the bytes build allocates, as the smallest measurement of
// several.
//
// The smallest, because anything else running can only add to a count of
// bytes allocated, so the minimum over a handful of runs is the structure and
// the rest is other people's noise. That holds for the cumulative count and not
// for the live heap, which this once read: a collection between the two
// readings frees whatever else had become garbage, so a live-heap delta can be
// pulled down as well as pushed up, and under the race detector on a busy
// machine the small table's delta came out low enough to put the large one at
// 2.6 times it. What the test asks is whether the table allocates for the
// occupancy up front, and the bytes it allocates are that question.
func heapBytes(build func() any) uint64 {
	best := uint64(0)
	for range 8 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		v := build()
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(v)
		if n := after.TotalAlloc - before.TotalAlloc; best == 0 || n < best {
			best = n
		}
	}
	return best
}

// An occupancy the directory cannot keep is refused rather than reduced to one
// it can. A caller whose number was quietly lowered has a table keeping an
// occupancy they never named, nothing in the configuration or the traits to say
// so, and a bake-off row whose column moved while the store did not. That is the
// shape of the defect this checkpoint most recently shipped, in the other
// direction: a field nothing read.
func TestAnOccupancyTheDirectoryCannotKeepIsRefused(t *testing.T) {
	refused := []struct {
		name string
		size int
	}{
		{"a negative occupancy", -1},
		{"an occupancy past what a directory keeps", 1<<24 + 1},
	}

	for _, b := range builders() {
		for _, c := range refused {
			t.Run(b.name+"/"+c.name, func(t *testing.T) {
				defer func() {
					if recover() == nil {
						t.Errorf("a SegmentSize of %d was accepted, so the table is keeping some "+
							"other occupancy and nothing says which", c.size)
					}
				}()
				b.new(dir.Config{Shards: 1, SegmentSize: c.size})
			})
		}
		// The bound itself is a value, not a refusal: it is the largest
		// occupancy that can be kept, so it has to be keepable.
		t.Run(b.name+"/the bound itself", func(t *testing.T) {
			e := b.new(dir.Config{Shards: 1, SegmentSize: 1 << 24})
			set(t, e, "k", "v")
			if _, ok := e.Get(e.Hash("k"), "k", 0); !ok {
				t.Error("a table built at the largest occupancy it accepts cannot read back a key")
			}
		})
	}
}

// writeMany writes keys through the batch path, atomic or not.
func writeMany(t *testing.T, e *dir.Table, keys []string, atomicBatch bool) {
	t.Helper()
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = e.Hash(k)
	}
	_, err := e.UpdateMany(hs, keys, 0,
		func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}, atomicBatch)
	if err != nil {
		t.Fatalf("writing %d keys as a batch: %v", len(keys), err)
	}
}

func TestASnapshotIsOneInstantAcrossShards(t *testing.T) {
	for _, b := range builders() {
		t.Run(b.name, func(t *testing.T) {
			enginetest.RunSnapshotIsOneInstant(t, func(*testing.T) engine.Engine {
				return b.new(dir.Config{Shards: enginetest.SnapshotShards})
			})
		})
	}
}
