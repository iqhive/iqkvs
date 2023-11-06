package cowrcu_test

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/memory/internal/cowrcu"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return cowrcu.New(cowrcu.Config{Shards: 4})
	})
}

// One shard is the worst case for this engine and not only for its write cost:
// every reader and every writer meets on one ring, so a slot that is leaked or
// retired twice shows up here and is hidden by many shards.
func TestSingleShardTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return cowrcu.New(cowrcu.Config{Shards: 1})
	})
}

// The claim of the design, stated as a test: once a shard's ring is warm,
// publishing allocates nothing however many writes arrive. If this fails the
// engine is RM-B with a guard on the read path, which is the worst of both and
// would pass every other test here.
//
// It counts allocations rather than reading GenerationsAllocated. That counter
// cannot exceed three per shard whatever the table does, because the ring
// fills each slot's payload once and never clears it, so an assertion on it is
// an assertion about the ring's shape and holds for any table body at all.
// Rewriting reserve to clone a fresh map on every publication, which is
// exactly the mutation this test exists to catch, left the old assertion
// passing and moved this one from zero allocations to four.
func TestAPublicationAllocatesNothing(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 1})

	count := 512
	for i := 0; i < count;

	// Warm every slot before measuring, since the first three publications on
	// a shard legitimately allocate their payloads.
	i++ {

		set(t, tbl, "k"+strconv.Itoa(i), "v")

	}

	count2 := 8
	for i := 0; i < count2;

	// Everything the measurement does not mean to count is built outside it:
	// the values, because strconv.Itoa allocates, and the update function,
	// because a closure created per call allocates once for its capture. What
	// is left inside is the write and the publication.
	i++ {

		set(t, tbl, "warm", strconv.Itoa(i))

	}

	values := make([]string, 256)
	for i := range values {
		values[i] = strconv.Itoa(i)
	}
	var value string
	apply := func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	}
	h := tbl.Hash("k1")

	i := 0
	got := testing.AllocsPerRun(200, func() {
		i++
		value = values[i%len(values)]
		if _, err := tbl.Update(h, "k1", 0, apply); err != nil {
			t.Fatal(err)
		}
	})
	if got > 0 {
		t.Errorf("a publication on a warm 512-entry shard allocated %v times, want none", got)
	}
}

// The ring hands a slot back carrying the generation from two publications
// ago, so a slot that is not emptied before it is refilled resurrects every key
// deleted since then.
//
// This has no other cover. Deleting the clear in reserve leaves the whole suite
// passing, because every existing deletion test reads the key back immediately,
// when it is genuinely absent from the freshly built generation, and none looks
// again after two further publications.
func TestARecycledGenerationIsEmptiedBeforeItIsRefilled(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 1})
	set(t, tbl, "victim", "value")
	del(t, tbl, "victim")

	count3 := 6
	for i := 0; i < count3; i++ {

		set(t, tbl, "other", strconv.Itoa(i))
		if _, found := tbl.Get(tbl.Hash("victim"), "victim", 0); found {
			t.Fatalf("the deleted key came back after %d further publications; "+
				"a recycled generation was refilled without being emptied", i+1)
		}

	}

}

// A published generation must be immutable while anyone can reach it, which is
// what a snapshot taken before a run of writes proves from the outside.
func TestWritesDoNotDisturbAnEarlierSnapshot(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 1})
	set(t, tbl, "k", "first")

	view := tbl.Snapshot()
	defer view.Release()

	count4 := 100
	for i := 0; i < count4; i++ {

		set(t, tbl, "k"+strconv.Itoa(i), "v")

	}

	set(t, tbl, "k", "second")

	r, found := view.Get(tbl.Hash("k"), "k", 0)
	if !found || r.Val != "first" {
		t.Errorf("the snapshot shows %q found=%v; a generation changed underneath it", r.Val, found)
	}
	if view.Len() != 1 {
		t.Errorf("the snapshot grew to %d entries", view.Len())
	}
}

// A snapshot here copies rather than pinning, precisely so that a caller can
// hold one for as long as it likes without stopping the writers. A snapshot
// that captured ring slots would let two of them stall a shard for ever, so
// this is the test that would catch a well-meaning optimisation back to
// captured pointers.
func TestHeldSnapshotsDoNotStallWriters(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 1})
	set(t, tbl, "k", "v")

	views := make([]engine.Snapshot, 0, 4)

	for remaining := 4; remaining > 0; remaining-- {

		v := tbl.Snapshot()
		defer v.Release()
		views = append(views, v)
		set(t, tbl, "k", "v")

	}

	done := make(chan struct{})
	go func() {
		defer close(done)

		count5 := 100
		for i := 0; i < count5; i++ {

			set(t, tbl, "k", strconv.Itoa(i))

		}

	}()

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatalf("writers made no progress with %d snapshots held", len(views))
	}
}

// Range walks a generation it holds a guard on, so a callback that writes to
// the same shard is the one caller that can stall itself. It must not: the ring
// keeps a spare slot for exactly this, and an engine that deadlocked here would
// deadlock under any iterator that writes what it sees.
func TestWritingFromInsideRangeMakesProgress(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 1})

	count6 := 8
	for i := 0; i < count6; i++ {

		set(t, tbl, "k"+strconv.Itoa(i), "v")

	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		tbl.Range(0, func(k string, _ engine.Record) bool {
			set(t, tbl, k+"-copy", "v")
			return true
		})
	}()

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("a write from inside Range never completed")
	}
	if got := tbl.Len(); got != 16 {
		t.Errorf("the table holds %d entries, want 16", got)
	}
}

// Readers must keep the records they were given after their guard is dropped.
// The ring recycles the map's storage and never the strings a record refers to,
// and this is the test that says so: the values are checked long after the
// generations that held them have been rebuilt many times over.
func TestRecordsOutliveTheGenerationTheyCameFrom(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 1})
	const keys = 32

	count7 := keys
	for i := 0; i < count7; i++ {

		set(t, tbl, "k"+strconv.Itoa(i), "value-"+strconv.Itoa(i))

	}

	held := make([]engine.Record, 0, keys)

	count8 := keys
	for i := 0; i < count8; i++ {

		k := "k" + strconv.Itoa(i)
		r, ok := tbl.Get(tbl.Hash(k), k, 0)
		if !ok {
			t.Fatalf("%q was not found", k)
		}
		held = append(held, r)

	}

	count9 := 500
	for i := 0; i < count9; i++ {

		set(t, tbl, "churn"+strconv.Itoa(i), "v")

	}

	for i, r := range held {
		if want := "value-" + strconv.Itoa(i); r.Val != want {
			t.Errorf("a record read earlier now says %q, want %q", r.Val, want)
		}
	}
}

// Readers, iterators and snapshot takers all hold guards, and writers publish
// underneath them. This is the shape that breaks a reclamation scheme: the race
// detector sees a generation reused while it is being read, and the value check
// sees one that was rebuilt into something that was never published.
func TestConcurrentReadersIteratorsAndWriters(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 2})
	const (
		keys    = 48
		writers = 3
		readers = 4
		rounds  = 400
	)

	count10 := keys
	for i := 0; i < count10; i++ {

		set(t, tbl, "k"+strconv.Itoa(i), "0")

	}

	var writeWG, readWG sync.WaitGroup
	stop := make(chan struct{})
	var mu sync.Mutex
	var bad []string

	report := func(msg string) {
		mu.Lock()
		defer mu.Unlock()
		bad = append(bad, msg)
	}

	count11 := writers
	for w := 0; w < count11; w++ {
		w := w
		writeWG.Add(1)
		go func() {
			defer writeWG.Done()

			count12 := rounds
			for i := 0; i < count12; i++ {

				k := "k" + strconv.Itoa((w*rounds+i)%keys)
				set(t, tbl, k, strconv.Itoa(i))

			}

		}()

	}

	count13 := readers
	for r := 0; r < count13; r++ {
		r := r
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				switch r % 3 {
				case 0:
					{
						count14 := keys
						for i := 0; i < count14; i++ {

							k := "k" + strconv.Itoa(i)
							if rec, ok := tbl.Get(tbl.Hash(k), k, 0); ok {
								if _, err := strconv.Atoi(rec.Val); err != nil {
									report("a read returned a value that was never written: " + rec.Val)
									return
								}
							}

						}
					}
				case 1:
					n := 0
					tbl.Range(0, func(_ string, rec engine.Record) bool {
						n++
						if _, err := strconv.Atoi(rec.Val); err != nil {
							report("an iteration returned a value that was never written: " + rec.Val)
							return false
						}
						return true
					})
					// Every seeded key is present throughout, so an iteration
					// that misses one has walked a generation being rebuilt.
					if n < keys {
						report("an iteration visited " + strconv.Itoa(n) + " of " + strconv.Itoa(keys) + " keys")
						return
					}
				case 2:
					view := tbl.Snapshot()
					if got := view.Len(); got != keys {
						report("a snapshot holds " + strconv.FormatInt(got, 10) + " entries")
						view.Release()
						return
					}
					view.Release()
				}
			}
		}()

	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	for _, msg := range bad {
		t.Error(msg)
	}
}

func TestStatsReportPublicationsAndRetention(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 4})

	count15 := 10
	for i := 0; i < count15; i++ {

		set(t, tbl, "k"+strconv.Itoa(i), "v")

	}

	stats := &iqkvs.Stats{}
	tbl.Stats(stats)
	// The empty generation each shard publishes when the table is built is not
	// counted, so that this number means the same thing here as it does under
	// RM-B: one publication per write. The bake-off compares the two columns
	// directly, and a constant offset would make this engine look busier than
	// it is.
	if want := uint64(10); stats.Publications != want {
		t.Errorf("Publications = %d, want %d", stats.Publications, want)
	}
	if stats.StructuralPublications != stats.Publications {
		t.Errorf("StructuralPublications = %d, Publications = %d; every write here is structural",
			stats.StructuralPublications, stats.Publications)
	}
	// SupersededTablesLive is deliberately not asserted. A slot is
	// unreusable either because a reader holds it or because the writer has
	// just re-reserved it, and this cannot tell those apart, so the value is
	// sampling-dependent even with no reader anywhere. The earlier assertion
	// here read a zero as proof of no leaked guard, which is backwards: a
	// permanently leaked guard reports zero once two further publications
	// move the retired pointer past it.
	if stats.GCPointersPerEntry != 6 {
		t.Errorf("GCPointersPerEntry = %v, want 6: three generations are permanently "+
			"reachable from the slot array, so the collector marks all of them", stats.GCPointersPerEntry)
	}
}

func TestTraitsDescribeWhatIsRealAndNothingMore(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 2})
	tr := tbl.Traits()
	if !tr.Snapshot {
		t.Error("Snapshot is reported as absent although the table implements Snapshotter")
	}
	if _, ok := any(tbl).(engine.Snapshotter); !ok {
		t.Error("the table claims snapshots without implementing Snapshotter")
	}
	// Range walks a map, and shard by shard at that. Claiming order or one
	// instant would make the front end build a descriptor that promises
	// something the table cannot keep.
	if tr.Ordered {
		t.Error("Ordered is claimed although Range walks a hash map")
	}
	if tr.RangeIsConsistent {
		t.Error("RangeIsConsistent is claimed although Range walks shard by shard")
	}
}

// The guard a read takes is sixty-four bytes of stack, and it has to stay on
// the stack. If it ever escaped, every read of an engine whose whole purpose is
// to keep the collector out of the way would allocate, and escape analysis is
// not a property a comment can hold in place.
func TestReadsDoNotAllocate(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 4})
	set(t, tbl, "k", "v")
	h := tbl.Hash("k")

	var missing int
	allocs := testing.AllocsPerRun(200, func() {
		if _, ok := tbl.Get(h, "k", 0); !ok {
			missing++
		}
	})
	if missing != 0 {
		t.Fatalf("%d read(s) missed a key that was present", missing)
	}
	if allocs != 0 {
		t.Errorf("a read allocated %v times, want 0", allocs)
	}
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Errorf("writing %q: %v", key, err)
	}
}

func del(t *testing.T, e engine.Engine, key string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Errorf("deleting %q: %v", key, err)
	}
}
