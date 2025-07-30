package cells

import (
	"context"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
)

// BenchmarkBalsweepTombstones is tombstone saturation: repeated insert and
// delete of distinct keys through a window, per candidate, on one goroutine
// at ten reads per write, with what the churn left behind reported beside
// the tails.
//
// A delete of an open-addressed entry leaves a marker the next insert may or
// may not reuse, and an engine that never reclaims its markers fills its
// table with them: its probes lengthen, its footprint grows past its live
// set, and eventually it rebuilds in one piece. The cell inserts keys from a
// ring many times the size of the live window and deletes the oldest live
// key turn about, so that every insert is of a key whose slot was freed long
// ago and never of one the table just gave back, which is the sequence that
// fills a table with markers; [balsweepChurn] is that writer. It reads the
// populated keys in between, so the read tail shows what the markers cost a
// probe.
//
// It reports what the runtime saw of the residue, isolated from everything
// else the run allocated and read against a control store holding the same
// live entries and nothing else, in the way [balsweepMeasureResidue]
// describes, beside what the store claims about itself: its index bytes
// against the control's, and its marker count, which is a claim only some
// engines make. The first draft reported the heap in use across the timed
// loop from a collection before and after, which is the collector's own
// housekeeping and not the store's; the second isolated each store by
// dropping it under forced collections and charged the control alone for the
// populated keys, because the cell's own references decided which store was
// charged for them. TestBalsweepResidueIsolatesTheStore fails on both.
func BenchmarkBalsweepTombstones(b *testing.B) { balsweepRunCells(b, balsweepTombstoneCells()) }

// balsweepTombstoneParams returns the parameters of one tombstone cell.
func balsweepTombstoneParams(engine string) harness.Params {
	return harness.Params{
		Engine: engine, Ratio: balsweepRatio, Write: harness.Churn,
		Keys: scaleKeys(balsweepKeys), KeyLen: balsweepKeyLen, ValueLen: balsweepValueLen,
		Dist: harness.Uniform, HitRate: 100,
	}
}

// balsweepTombstoneName renders a tombstone cell's name: the harness's
// parameters, then the shard count, the size the store was built for, the
// ring and the window, because all four decide what the churn does to a
// table.
func balsweepTombstoneName(e balsweepEngine, p harness.Params) string {
	return p.Name() + balsweepShardSegment(e, balsweepShards, false) +
		"/expect=" + balsweepExpectLabel(e, p.Keys) +
		"/ring=" + strconv.Itoa(balsweepTombstoneRing) + "/window=" + strconv.Itoa(balsweepTombstoneWindow)
}

// balsweepTombstoneCells builds the tombstone cells.
func balsweepTombstoneCells() []balsweepCell {
	engines := balsweepEngines()
	out := make([]balsweepCell, 0, len(engines))
	for _, e := range engines {
		p := balsweepTombstoneParams(e.name)
		out = append(out, balsweepCell{
			name: balsweepTombstoneName(e, p),
			run:  func(b *testing.B) { balsweepRunTombstones(b, e, p) },
		})
	}
	return out
}

// balsweepFootprint returns the live heap bytes a store holds, and drops it.
//
// It is the live heap with the store reachable less the live heap once the
// store has been closed and the caller's pointer to it cleared, each after
// the forced collections [layoutSampleHeap] makes. Whatever else is reachable
// at both readings cancels, and what remains is what the store alone kept
// alive: its tables, its records, its markers, the values it copied, and
// whichever keys nothing but the store still referenced, because a key
// string the caller's own slice holds at both readings is charged to neither
// and one the caller has let go of is charged to the store, on every engine
// that keeps the string rather than copying its bytes. A caller reading two
// stores against each other therefore holds the same references through
// both stores' readings or through neither's, and [balsweepMeasureResidue]
// says which it does for which keys. The first draft's reading before and
// after the loop was a reading of everything the loop allocated and
// everything the collector did about it, and the store was the smallest
// part of the difference.
//
// It fails the cell when the heap did not shrink, because a store something
// still holds, a goroutine of its own that did not stop or a reference the
// cell forgot, is not measured by this, and a difference near zero would
// otherwise read as a store that costs nothing.
func balsweepFootprint(tb testing.TB, s **memory.Balanced) int64 {
	tb.Helper()
	held := layoutSampleHeap(tb).live
	balsweepClose(tb, *s)
	*s = nil
	dropped := layoutSampleHeap(tb).live
	if held <= dropped {
		tb.Fatalf("the live heap was %.0f bytes with the store held and %.0f once it was closed and dropped, so something still holds the store and its footprint cannot be isolated", held, dropped)
	}
	return int64(held - dropped)
}

// balsweepRingKey renders key j of the tombstone cell's ring, above the
// populated keys and the spare range, as an allocation of its own, so that a
// store that keeps the string keeps it one key at a time and the footprint
// charges it one key at a time.
func balsweepRingKey(p harness.Params, j int) string {
	return harness.MakeKey(2*p.Keys+j%balsweepTombstoneRing, p.KeyLen)
}

// balsweepRingKeys returns the whole ring.
func balsweepRingKeys(p harness.Params) []string {
	out := make([]string, balsweepTombstoneRing)
	for i := range out {
		out[i] = balsweepRingKey(p, i)
	}
	return out
}

// balsweepChurn is a churn through a ring: the tombstone cell's writer, and
// each goroutine's writer on the write tail's churn row. It walks the ring
// it is given, inserting until the window is full and then deleting the
// oldest live key and inserting the next turn about, so that the live set
// stays the window's size while every insert is of a key the store does not
// hold and every delete of one it does; on a table that keeps a marker where
// a key was, an insert past the first lap of the ring takes a slot that was
// freed a ring's length of inserts ago. It is a type rather than the loop
// body so that a test can drive the same churn on a store and hold every
// write to its class, and it holds no store, so that once the tombstone
// cell's loop is over it holds the ring and nothing a footprint is taken of.
type balsweepChurn struct {
	ring   []string
	window int
	values [][]byte
	// head is how many keys have been inserted and tail how many deleted, so
	// that the ring keys from tail to head are the live ones; writes counts
	// both.
	head, tail, writes int
}

// do makes the next write on the store.
func (c *balsweepChurn) do(ctx context.Context, s *memory.Balanced) error {
	del := c.writes%2 == 1 && c.head-c.tail > c.window
	v := c.values[c.writes%len(c.values)]
	c.writes++
	if del {
		key := c.ring[c.tail%len(c.ring)]
		c.tail++
		return s.Delete(ctx, key)
	}
	key := c.ring[c.head%len(c.ring)]
	c.head++
	return s.Set(ctx, key, v)
}

// live returns how many ring keys the churn has left in the store.
func (c *balsweepChurn) live() int { return c.head - c.tail }

// balsweepResidue is what the runtime saw of a churn: the churned store's
// bytes per live entry, a control's, and the difference, with the same
// difference in the index bytes the store claims beside it.
type balsweepResidue struct {
	churned, clean, residue, indexResidue float64
}

// balsweepMeasureResidue measures what the churned store holds, closes and
// drops it, builds the control in its place, populates it the way the
// churned store was populated with the keys the churn left live, measures
// that, and returns the difference per live entry. The churn is handed over
// so that its ring can be let go of before the first reading, and it comes
// back holding no ring.
//
// The control is built on the churned store's own hasher, seed and all, so
// that the two lay their entries out alike and the difference between them
// is the churn's and not the seed's: two stores of one kind populated alike
// but seeded apart put different counts in each shard, and on a kind whose
// shard grows in steps that is a step's worth of bytes between two stores
// that differ in nothing else.
//
// What the caller references at a reading decides what the reading charges
// to the store, as [balsweepFootprint] says, and the rule here is one rule
// for both stores. The populated keys, which both hold and neither removes,
// are referenced through every reading and charged to neither; the
// runtime.KeepAlive at the end is what holds them, because a slice that is
// not used again is dead to the collector whatever the code below its last
// use looks like. The ring keys are referenced by nothing but a store at any
// reading: the churn lets go of its ring here before the first, and the
// control's live keys are rendered one by one as they are written and
// referenced by nothing but the control afterwards. Each store is then
// charged for the ring keys it alone keeps alive, which for the control is
// its live entries' and for the churned store is those and whatever its
// markers still point at. The second draft held the ring and the populated
// keys through the churned store's readings and used neither afterwards, so
// that the control alone was charged for the populated keys' bytes on every
// engine.
func balsweepMeasureResidue(tb testing.TB, cfg balsweepConfig, s **memory.Balanced, c *balsweepChurn, keys []string, p harness.Params, value []byte) balsweepResidue {
	tb.Helper()
	ctx := context.Background()
	head, tail := c.head, c.tail
	c.ring = nil
	live := int64(len(keys)) + int64(head-tail)
	churnedStats := (*s).Stats()
	churned := balsweepFootprint(tb, s)

	ctl, err := balsweepBuild(cfg)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if ctl != nil {
			balsweepClose(tb, ctl)
		}
	})
	balsweepPopulateLive(tb, ctl, keys, p, head, tail, value)
	if n, err := ctl.Len(ctx); err != nil || n != live {
		tb.Fatalf("the control holds %d keys against %d live in the churned store (%v)", n, live, err)
	}
	control := ctl.Stats()
	clean := balsweepFootprint(tb, &ctl)
	runtime.KeepAlive(keys)
	runtime.KeepAlive(value)

	per := float64(live)
	return balsweepResidue{
		churned:      float64(churned) / per,
		clean:        float64(clean) / per,
		residue:      float64(churned-clean) / per,
		indexResidue: float64(churnedStats.IndexBytes-control.IndexBytes) / per,
	}
}

// balsweepPopulateLive puts a control store into the state the churned store
// would be in had its deletes left nothing behind: the populated keys through
// the same population the cell's setup made, and then the ring keys from tail
// to head, one write each in the order the churn inserted them, which is how
// the churned store received them. Each ring key is rendered as it is written
// and held by nothing but the store afterwards, for the reason
// [balsweepMeasureResidue] gives.
func balsweepPopulateLive(tb testing.TB, s *memory.Balanced, keys []string, p harness.Params, head, tail int, value []byte) {
	tb.Helper()
	if err := balsweepPopulate(s, keys, value); err != nil {
		tb.Fatal(err)
	}
	ctx := context.Background()
	for j := tail; j < head; j++ {
		if err := s.Set(ctx, balsweepRingKey(p, j), value); err != nil {
			tb.Fatal(err)
		}
	}
}

// balsweepRunTombstones runs one tombstone cell.
//
// The churned store is closed and dropped by the cell itself once the loop
// is over, because measuring what it holds means dropping it, and the
// cleanup closes it only for a cell that failed before then; the control it
// is read against is built after it has gone, so that the two footprints are
// taken over the same live heap, on the hasher the churned store was built
// with, for the reason [balsweepMeasureResidue] gives.
func balsweepRunTombstones(b *testing.B, e balsweepEngine, p harness.Params) {
	ctx := context.Background()
	var (
		s      *memory.Balanced
		keys   []string
		values [][]byte
		churn  *balsweepChurn
		trace  harness.Trace
		before iqkvs.Stats
	)
	cfg := balsweepConfig{engine: e, expected: balsweepExpectedFor(e, p.Keys), shards: balsweepShardsFor(e, balsweepShards), hasher: ihash.NewMaphash()}
	harness.Setup(b, func() {
		var err error
		if s, err = balsweepBuild(cfg); err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() {
			if s != nil {
				balsweepClose(b, s)
			}
		})
		keys, values = p.KeySet(), p.Values()
		if err := balsweepPopulate(s, keys, values[0]); err != nil {
			b.Fatal(err)
		}
		churn = &balsweepChurn{ring: balsweepRingKeys(p), window: balsweepTombstoneWindow, values: values}
		trace = harness.NewTrace(p.Dist, p.Keys, balsweepTraceLen)
		statsVerify(b, s, keys, values[0])
		before = s.Stats()
	})

	rd := balsweepNewTail(balsweepReadSampleEvery)
	wr := balsweepNewTail(balsweepWriteSampleEvery)
	reads, hits, local := 0, 0, 0
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		k := trace.At(i)
		{

			takeBranch := harness.IsWrite(i, 0, p.Ratio)
			if takeBranch {
				sampled := wr.sample()
				var t time.Time
				if sampled {
					t = time.Now()
				}
				err := churn.do(ctx, s)
				if sampled {
					wr.add(int64(time.Since(t)))
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			if !takeBranch {
				sampled := rd.sample()
				var t time.Time
				if sampled {
					t = time.Now()
				}
				v, found, err := s.Get(ctx, keys[k])
				if sampled {
					rd.add(int64(time.Since(t)))
				}
				if err != nil {
					b.Fatal(err)
				}
				if found {
					local += len(v)
					hits++
				}
				reads++
			}
		}
		i++
	}
	b.StopTimer()
	sink = local
	after := s.Stats()
	writes := churn.writes

	report(b, reads, writes, p.Ratio)
	balsweepReportTail(b, "read", []*balsweepTail{rd}, balsweepLoopOf(balsweepTailSuite))
	balsweepReportTail(b, "write", []*balsweepTail{wr}, balsweepLoopOf(balsweepTailSuite))
	live := int64(p.Keys) + int64(churn.live())
	b.ReportMetric(float64(churn.head), "inserted")
	b.ReportMetric(float64(churn.tail), "deleted")
	b.ReportMetric(float64(after.Resizes-before.Resizes)/float64(max(writes, 1)), "resizes/write")
	// The store's own word for what the churn left, under a unit that says it
	// is a claim: only some engines count their markers, and one that does
	// not reports zero here whatever its table holds.
	b.ReportMetric(float64(after.Tombstones), "tombstones-claim")
	b.ReportMetric(float64(after.Entries), "entries-claim")

	if hits != reads {
		b.Fatalf("every read is of a populated key and %d of %d missed", reads-hits, reads)
	}
	n, err := s.Len(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if n != live {
		b.Fatalf("the store holds %d keys and the cell inserted %d and deleted %d over %d populated ones", n, churn.head, churn.tail, p.Keys)
	}
	statsVerify(b, s, keys, values[0])

	// The residue: what the churned store holds less what a store holding
	// the same live entries and nothing else holds, from the runtime, and
	// the same difference in the index bytes the store claims, on the
	// engines that count them.
	r := balsweepMeasureResidue(b, cfg, &s, churn, keys, p, values[0])
	b.ReportMetric(r.churned, "churned-B/live")
	b.ReportMetric(r.clean, "clean-B/live")
	b.ReportMetric(r.residue, "residue-B/live")
	b.ReportMetric(r.indexResidue, "index-residue-claim-B/live")
	runtime.KeepAlive(values)
}
