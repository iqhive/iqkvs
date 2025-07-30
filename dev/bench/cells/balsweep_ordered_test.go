package cells

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/memory"
)

// BenchmarkBalsweepOrdered stands where B-BAL-10 is specified: the ordered
// scan on the Balanced side, on the one table that honours it, built through
// the balanced front end with the order off and on, in the three measures
// the ReadMostly side takes so that the two sides read against each other:
// the write tail, on the overwrite the order does not touch and on the churn
// it splices into; the bytes an entry costs; and the ordered range scan the
// order is bought for, through the store's bounded scan with the order on
// and through a full walk sorted by the caller with it off, which is the
// only route to an ordered range a store without the order offers (decision
// point 42). It is not the measurement the design names, which is a
// maintained ordered index on a Balanced table, because no such index is
// built; what a caller of the Balanced side can get today is the arena
// table's sorted generations through this front end, and that is what these
// cells measure, under names that say so.
func BenchmarkBalsweepOrdered(b *testing.B) { balsweepRunCells(b, balsweepOrderedCells()) }

// The measures of the ordered pair, the scan's routes, and its range.
const (
	balsweepMeasureWrite     = "write"
	balsweepMeasureFootprint = "footprint"
	balsweepMeasureScan      = "scan"
	balsweepRouteRange       = "range"
	balsweepRouteSort        = "sort"
	// balsweepScanLimit is how many keys one range scan asks for, which is
	// the ReadMostly side's limit so that the two rows read against each
	// other.
	balsweepScanLimit = 100
)

// balsweepOrderedKind is the one kind that honours the ordered scan option.
func balsweepOrderedKind() balsweepEngine {
	return balsweepEngine{name: statsEngineName(memory.EngineRMK), kind: memory.EngineRMK}
}

// balsweepOrderedMeasures returns the three measures of the pair.
func balsweepOrderedMeasures() []string {
	return []string{balsweepMeasureWrite, balsweepMeasureFootprint, balsweepMeasureScan}
}

// balsweepOrderedWrites returns the write classes the write measure times: an
// overwrite, which the option does not touch, and a churn, which is the class
// the option adds its work to.
func balsweepOrderedWrites() []harness.WriteType {
	return []harness.WriteType{harness.Overwrite, harness.Churn}
}

// balsweepOrdered is one cell of the ordered pair.
type balsweepOrdered struct {
	measure string
	ordered bool
	// write is the write measure's class, and empty on the other measures.
	write harness.WriteType
}

// params returns the harness parameters every ordered cell shares: the arena
// kind at the file's key count. The write measure sets the class and runs
// writes only, because the writes that insert or remove a key are the ones
// the order costs.
func (o balsweepOrdered) params() harness.Params {
	return harness.Params{
		Engine: balsweepOrderedKind().name, Ratio: 0, Write: o.write,
		Keys: scaleKeys(balsweepKeys), KeyLen: balsweepKeyLen, ValueLen: balsweepValueLen,
		Dist: harness.Uniform, HitRate: 100,
	}
}

// route returns the scan measure's route, which follows the option: the
// store's bounded range with the order on, and the caller's sort of a full
// walk with it off.
func (o balsweepOrdered) route() string {
	if o.ordered {
		return balsweepRouteRange
	}
	return balsweepRouteSort
}

// name renders the cell. Every cell carries the measure first, then the
// engine and the shape in the harness's style, then the front end, the shard
// count and the setting, because the arena kind's every other row is through
// the other front end and a row of it through this one has to say so. The
// write measure carries its class and its ratio through the harness; the
// other two have neither and carry what applies, the scan its route and its
// limit.
func (o balsweepOrdered) name() string {
	p := o.params()
	on := "off"
	if o.ordered {
		on = "on"
	}
	tail := "/front=" + balsweepOrderedFront + "/shards=" + strconv.Itoa(balsweepShards) + "/ordered=" + on
	switch o.measure {
	case balsweepMeasureWrite:
		return "measure=" + o.measure + "/" + p.Name() + tail
	case balsweepMeasureScan:
		tail += "/route=" + o.route() + "/limit=" + strconv.Itoa(balsweepScanLimit)
	}
	return "measure=" + o.measure + "/engine=" + p.Engine +
		"/keys=" + strconv.Itoa(p.Keys) +
		"/klen=" + strconv.Itoa(p.KeyLen) +
		"/val=" + strconv.Itoa(p.ValueLen) +
		tail
}

// run runs the cell's measure.
func (o balsweepOrdered) run(b *testing.B) {
	switch o.measure {
	case balsweepMeasureWrite:
		balsweepRunOrderedWrite(b, o)
	case balsweepMeasureFootprint:
		balsweepRunOrderedFootprint(b, o)
	default:
		balsweepRunOrderedScan(b, o)
	}
}

// balsweepOrderedCells builds the ordered pair: each measure, off then on,
// the write measure once per class.
func balsweepOrderedCells() []balsweepCell {
	out := make([]balsweepCell, 0, (len(balsweepOrderedWrites())+len(balsweepOrderedMeasures())-1)*2)
	for _, measure := range balsweepOrderedMeasures() {
		for _, ordered := range []bool{false, true} {
			writes := []harness.WriteType{""}
			if measure == balsweepMeasureWrite {
				writes = balsweepOrderedWrites()
			}
			for _, w := range writes {
				o := balsweepOrdered{measure: measure, ordered: ordered, write: w}
				out = append(out, balsweepCell{name: o.name(), run: o.run})
			}
		}
	}
	return out
}

// balsweepCheckOrdering fails the cell if the store does not describe itself
// the way the row is named: bytewise order and the ordered scan capability on
// the row that asked for them, and neither on the row that did not.
func balsweepCheckOrdering(b *testing.B, s *memory.Balanced, ordered bool) {
	b.Helper()
	d := s.Descriptor()
	orders := d.Ordering == iqkvs.Bytewise && d.Capabilities.Has(iqkvs.CapOrderedScan)
	if orders != ordered {
		b.Fatalf("the row is named ordered=%v and the store reports ordering %s with ordered scan %v",
			ordered, d.Ordering, d.Capabilities.Has(iqkvs.CapOrderedScan))
	}
}

// balsweepOrderedSetup builds and populates the store an ordered cell
// measures, with the empty reading taken before the store is built so that
// the store itself is inside the difference the footprint measure reports.
// The population is one write at a time, which on the arena kind is what an
// atomic batch costs as well, so the table is in the state a caller's writes
// leave it in.
func balsweepOrderedSetup(b *testing.B, o balsweepOrdered) (s *memory.Balanced, keys []string, values [][]byte, empty, loaded harness.ExpiryResources) {
	b.Helper()
	p := o.params()
	keys, values = p.KeySet(), p.Values()
	empty = harness.ExpiryResourcesNow()
	s, err := balsweepBuild(balsweepConfig{engine: balsweepOrderedKind(), expected: p.Keys, shards: balsweepShards, ordered: o.ordered})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { balsweepClose(b, s) })
	balsweepCheckOrdering(b, s, o.ordered)
	ctx := context.Background()
	for _, k := range keys {
		if err := s.Set(ctx, k, values[0]); err != nil {
			b.Fatal(err)
		}
	}
	loaded = harness.ExpiryResourcesNow()
	statsVerify(b, s, keys, values[0])
	return s, keys, values, empty, loaded
}

// balsweepNextValue returns the value the next write to key k carries, so
// that consecutive writes to one key never carry the same bytes.
//
// The arena kind compares the bytes it is handed with the bytes it holds and
// files an equal write as a metadata change, which is its cheapest write
// class and not the class the overwrite row claims; a ring indexed by the
// write count hands a key visited a ring's length of writes apart the bytes
// it already holds. Advancing the key's own count by one per visit makes
// consecutive writes to one key consecutive ring entries, which never match,
// and the first overwrite of a key populated with the ring's first value is
// its second. TestBalsweepConsecutiveValuesDiffer holds it.
func balsweepNextValue(values [][]byte, visits []uint32, k int) []byte {
	visits[k]++
	return values[int(visits[k]%uint32(len(values)))]
}

// balsweepClassMismatch reports whether the writes an ordered write cell
// timed were counted by the store under the class the row claims: an
// overwrite must be a payload write and nothing else, because a metadata
// write would mean the store was handed the bytes it already held; a churn
// must be structural and nothing else, because inserting and deleting is the
// one thing that changes the set of keys.
func balsweepClassMismatch(w harness.WriteType, before, after iqkvs.Stats, writes int) error {
	structural := after.StructuralPublications - before.StructuralPublications
	payload := after.PayloadPublications - before.PayloadPublications
	metadata := after.MetadataPublications - before.MetadataPublications
	switch w {
	case harness.Churn:
		if structural != uint64(writes) || payload != 0 || metadata != 0 {
			return fmt.Errorf("the cell timed %d churn writes and the store counted %d structural, %d payload and %d metadata, so what was timed is not the structural class",
				writes, structural, payload, metadata)
		}
	default:
		if payload != uint64(writes) || structural != 0 || metadata != 0 {
			return fmt.Errorf("the cell timed %d overwrites and the store counted %d payload, %d structural and %d metadata, so what was timed is not the payload class",
				writes, payload, structural, metadata)
		}
	}
	return nil
}

// balsweepRunOrderedWrite runs the write measure: writes only, of one class,
// each timed, with the store's own count of what class it filed them under
// checked against the row once the loop is over.
//
// The churn inserts a spare key and then deletes it, so that every write
// changes the set of keys and the store's size never drifts by more than one.
func balsweepRunOrderedWrite(b *testing.B, o balsweepOrdered) {
	ctx := context.Background()
	p := o.params()
	var (
		s      *memory.Balanced
		keys   []string
		spare  []string
		values [][]byte
		visits []uint32
		trace  harness.Trace
		before iqkvs.Stats
	)
	harness.Setup(b, func() {
		s, keys, values, _, _ = balsweepOrderedSetup(b, o)
		spare = statsSpareKeys(p)
		visits = make([]uint32, p.Keys)
		trace = harness.NewTrace(p.Dist, p.Keys, balsweepTraceLen)
		before = s.Stats()
	})

	wr := balsweepNewTail(balsweepWriteSampleEvery)
	writes, i, j := 0, 0, 0
	b.ReportAllocs()
	for b.Loop() {
		var err error
		switch p.Write {
		case harness.Churn:
			{

				takeBranch := writes%2 == 0
				if takeBranch {
					{

						takeBranch := wr.sample()
						if takeBranch {
							t := time.Now()
							err = s.Set(ctx, spare[j], values[0])
							wr.add(int64(time.Since(t)))
						}
						if !takeBranch {
							err = s.Set(ctx, spare[j], values[0])
						}
					}
				}
				if !takeBranch {
					{

						takeBranch := wr.sample()
						if takeBranch {
							t := time.Now()
							err = s.Delete(ctx, spare[j])
							wr.add(int64(time.Since(t)))
						}
						if !takeBranch {
							err = s.Delete(ctx, spare[j])
						}
					}
					j++
					if j == len(spare) {
						j = 0
					}
				}
			}
		default:
			k := trace.At(i)
			v := balsweepNextValue(values, visits, k)
			{

				takeBranch := wr.sample()
				if takeBranch {
					t := time.Now()
					err = s.Set(ctx, keys[k], v)
					wr.add(int64(time.Since(t)))
				}
				if !takeBranch {
					err = s.Set(ctx, keys[k], v)
				}
			}
			i++
		}
		if err != nil {
			b.Fatal(err)
		}
		writes++
	}
	b.StopTimer()

	if err := balsweepClassMismatch(p.Write, before, s.Stats(), writes); err != nil {
		b.Fatal(err)
	}
	balsweepReportTail(b, "write", []*balsweepTail{wr}, balsweepLoopOf(balsweepScanSuite))
	b.ReportMetric(1, "writes/op")
	statsVerify(b, s, keys, values[0])
	n, err := s.Len(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if n < int64(p.Keys) || n > int64(p.Keys)+1 {
		b.Fatalf("the store holds %d keys after %s writes over %d populated ones", n, p.Write, p.Keys)
	}
	if o.ordered {
		balsweepCheckScanSorted(b, s, int(n))
	}
}

// balsweepRunOrderedFootprint runs the footprint measure: the heap in use
// per entry around the population, from the runtime, with what the store
// claims its index and its arena cost beside it, and a read as the timed
// loop so that the same row says what the option costs a read.
func balsweepRunOrderedFootprint(b *testing.B, o balsweepOrdered) {
	ctx := context.Background()
	p := o.params()
	var (
		s             *memory.Balanced
		keys          []string
		values        [][]byte
		empty, loaded harness.ExpiryResources
		trace         harness.Trace
	)
	harness.Setup(b, func() {
		s, keys, values, empty, loaded = balsweepOrderedSetup(b, o)
		trace = harness.NewTrace(p.Dist, p.Keys, balsweepTraceLen)
	})

	local, i := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		v, ok, err := s.Get(ctx, keys[trace.At(i)])
		if err != nil {
			b.Fatal(err)
		}
		if ok {
			local += len(v)
		}
		i++
	}
	b.StopTimer()
	sink = local

	built := s.Stats()
	n := float64(p.Keys)
	b.ReportMetric(float64(int64(loaded.HeapInuse)-int64(empty.HeapInuse))/n, "B/entry")
	b.ReportMetric(float64(built.IndexBytes)/n, "index-B/entry")
	b.ReportMetric(float64(built.ArenaBytes)/n, "arena-B/entry")
	b.ReportMetric(float64(built.IndexBytes+built.ArenaBytes)/n, "claimed-B/entry")
	statsVerify(b, s, keys, values[0])
}

// balsweepCheckScanSorted walks the store and fails the cell if the walk
// yields other than the expected number of keys or a key not greater than the
// one before it.
func balsweepCheckScanSorted(b *testing.B, s *memory.Balanced, want int) {
	b.Helper()
	n, prev := 0, ""
	for k, err := range s.Keys(context.Background(), iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			b.Fatal(err)
		}
		if n > 0 && k <= prev {
			b.Fatalf("the ordered walk yielded %q after %q", k, prev)
		}
		prev = k
		n++
	}
	if n != want {
		b.Fatalf("the walk yielded %d keys of %d", n, want)
	}
}

// balsweepScan produces an ordered range by the named route: the store's
// bounded scan from the start, or a full walk of the keys sorted and searched
// by the caller. The buffer is reused across scans so that the caller's sort
// route is charged for its sort and its walk and not for growing a slice.
func balsweepScan(ctx context.Context, s iqkvs.Scanner, route, start string, limit int, buf []string) ([]string, error) {
	buf = buf[:0]
	switch route {
	case balsweepRouteRange:
		for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Start: start, Limit: limit}) {
			if err != nil {
				return nil, err
			}
			buf = append(buf, k)
		}
		return buf, nil
	case balsweepRouteSort:
		for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
			if err != nil {
				return nil, err
			}
			buf = append(buf, k)
		}
		slices.Sort(buf)
		return balsweepExpectedRange(buf, start, limit), nil
	default:
		return nil, errors.New("balsweep: no such scan route: " + route)
	}
}

// balsweepExpectedRange returns the first limit keys at or above start in a
// sorted key set, which is what an ordered range scan is expected to return.
func balsweepExpectedRange(sorted []string, start string, limit int) []string {
	from := sort.SearchStrings(sorted, start)
	return sorted[from:min(from+limit, len(sorted))]
}

// balsweepRunOrderedScan runs the scan measure: the first keys at or above a
// start drawn from the key set, by the row's route, checked against the
// sorted key set before and after the timed loop.
func balsweepRunOrderedScan(b *testing.B, o balsweepOrdered) {
	ctx := context.Background()
	p := o.params()
	var (
		s      *memory.Balanced
		keys   []string
		sorted []string
		values [][]byte
		trace  harness.Trace
		buf    []string
	)
	check := func() {
		b.Helper()
		start := keys[trace.At(0)]
		got, err := balsweepScan(ctx, s, o.route(), start, balsweepScanLimit, buf)
		if err != nil {
			b.Fatal(err)
		}
		if want := balsweepExpectedRange(sorted, start, balsweepScanLimit); !slices.Equal(got, want) {
			b.Fatalf("a scan from key %d by the %s route returned %d keys and the sorted key set says %d, or they differ in order",
				trace.At(0), o.route(), len(got), len(want))
		}
	}
	harness.Setup(b, func() {
		s, keys, values, _, _ = balsweepOrderedSetup(b, o)
		sorted = slices.Sorted(slices.Values(keys))
		trace = harness.NewTrace(harness.Uniform, p.Keys, balsweepTraceLen)
		buf = make([]string, 0, p.Keys)
		check()
	})

	returned, scans, i := 0, 0, 0
	b.ReportAllocs()
	for b.Loop() {
		got, err := balsweepScan(ctx, s, o.route(), keys[trace.At(i)], balsweepScanLimit, buf)
		if err != nil {
			b.Fatal(err)
		}
		returned += len(got)
		scans++
		i++
	}
	b.StopTimer()
	sink = returned

	b.ReportMetric(float64(returned)/float64(max(scans, 1)), "keys/op")
	check()
	statsVerify(b, s, keys, values[0])
}
