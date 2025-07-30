package cells

import (
	"context"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// TestBalsweepStreamsAreTheirOwn holds the goroutines' streams to what the
// file comment promises of them: stream nought is the harness's own trace of
// the same distribution for as long as the shorter runs, no two streams are
// alike, every uniform stream reaches most of the key space, every Zipf
// stream concentrates on its hottest key, and every hot-key stream is key
// nought throughout.
func TestBalsweepStreamsAreTheirOwn(t *testing.T) {
	const keys = 10_000
	for _, dist := range []harness.Distribution{harness.Uniform, harness.Zipf} {
		streams := balsweepStreams(dist, keys, balsweepProcessors)
		trace := harness.NewTrace(dist, keys, balsweepStreamLen)
		for i := range balsweepStreamLen {
			if streams[0].at(i) != trace.At(i) {
				t.Fatalf("%s stream nought differs from the harness's trace at step %d: %d against %d", dist, i, streams[0].at(i), trace.At(i))
			}
		}
		for a := range streams {
			for b := a + 1; b < len(streams); b++ {
				if slices.Equal(streams[a].idx, streams[b].idx) {
					t.Errorf("%s streams %d and %d are one sequence", dist, a, b)
				}
			}
			seen := make([]int, keys)
			for i := range balsweepStreamLen {
				seen[streams[a].at(i)]++
			}
			distinct, top := 0, 0
			for _, n := range seen {
				if n > 0 {
					distinct++
				}
				top = max(top, n)
			}
			switch dist {
			case harness.Uniform:
				// A uniform stream longer than the key space reaches most of
				// it; a stream that reached under half would be walking
				// something narrower than the distribution it claims.
				if distinct < keys/2 {
					t.Errorf("uniform stream %d reaches %d of %d keys", a, distinct, keys)
				}
			default:
				// A Zipf stream at the harness's exponent puts a share of its
				// steps on one key that no uniform stream over this many keys
				// comes near.
				if top < balsweepStreamLen/50 {
					t.Errorf("zipf stream %d puts %d of %d steps on its hottest key, which is no concentration at all", a, top, balsweepStreamLen)
				}
			}
		}
	}
	for g, s := range balsweepStreams(balsweepHotKey, keys, balsweepProcessors) {
		for i := range balsweepStreamLen {
			if s.at(i) != 0 {
				t.Fatalf("hot-key stream %d visits key %d at step %d", g, s.at(i), i)
			}
		}
	}
}

// TestBalsweepKeyRangesAreDisjoint holds the key sets a cell builds apart
// from one another, at the smoke count and at the registered one: a pool or
// a ring that overlapped the populated keys would delete what the reads read,
// a ring that overlapped another goroutine's or the pool would make the count
// the cell checks a lie and an insert an overwrite. The pool held apart is
// the largest any row builds, so that every smaller one is held apart with
// it.
func TestBalsweepKeyRangesAreDisjoint(t *testing.T) {
	for _, keys := range []int{max(balsweepKeys/100, 100), balsweepKeys} {
		p := harness.Params{Keys: keys, KeyLen: balsweepKeyLen}
		seen := map[string]string{}
		claim := func(set string, ks []string) {
			for _, k := range ks {
				if other, dup := seen[k]; dup {
					t.Fatalf("at %d keys, %q is in %s and in %s", keys, k, other, set)
				}
				seen[k] = set
			}
		}
		claim("the populated keys", p.KeySet())
		claim("the spare range", statsSpareKeys(p))
		claim("the fresh pool", balsweepPoolKeys(p, balsweepLargestPool()))
		for g, r := range balsweepChurnRings(p, balsweepProcessors, balsweepChurnRing) {
			claim("the churn ring of goroutine "+strconv.Itoa(g), r)
		}
		seen = map[string]string{}
		claim("the populated keys", p.KeySet())
		claim("the spare range", statsSpareKeys(p))
		claim("the tombstone ring", balsweepRingKeys(p))
	}
}

// TestBalsweepFreshPoolOutlastsTheLoop holds the pool of every row that
// draws on one to the arithmetic it rests on, suite by suite: the suite that
// runs the row is registered at a loop no longer than the budget's, a run of
// as many iterations as that loop allows at the floor claims no more keys
// than the pool holds, and a smoke run of one iteration claims no more than
// the scaled pool holds; and holds the pool's claim to its end, so that the
// last chunk is cut at the pool and the claim after it says the pool is
// spent.
func TestBalsweepFreshPoolOutlastsTheLoop(t *testing.T) {
	for _, suite := range balsweepPoolSuites() {
		s, ok := suites.Lookup(suite)
		if !ok {
			t.Fatalf("no suite is registered as %q", suite)
		}
		if s.BenchTime <= 0 || s.BenchTime > harness.BenchTime {
			t.Fatalf("the %s suite runs its loops for %v, and the pool is sized for a loop inside the budget's %v", suite, s.BenchTime, harness.BenchTime)
		}
		runs := int64(s.BenchTime) * 6 / 5 / int64(balsweepFreshFloor)
		if runs <= 0 || runs > math.MaxInt32 {
			t.Fatalf("a loop of %v at %v an operation is %d iterations, which is not a run the framework makes", s.BenchTime, balsweepFreshFloor, runs)
		}
		pool := balsweepPoolFor(s.BenchTime)
		if need := balsweepFreshNeeded(int(runs)); !testing.Short() && need > pool {
			t.Errorf("a run of %d iterations, which is a loop of %v at %v an operation, claims %d keys and the %s pool holds %d", runs, s.BenchTime, balsweepFreshFloor, need, suite, pool)
		}
		if need := balsweepFreshNeeded(1); need > pool {
			t.Errorf("a smoke run of one iteration claims %d keys and the %s pool holds %d", need, suite, pool)
		}
		if pool%balsweepFreshPoolRound != 0 && !testing.Short() {
			t.Errorf("the %s pool of %d is not a multiple of %d, so its name is not the round number it is meant to be", suite, pool, balsweepFreshPoolRound)
		}
	}

	small := &balsweepKeyPool{keys: make([]string, 2*balsweepFreshChunk+3)}
	var claimed int
	for {
		lo, hi, ok := small.claim()
		if !ok {
			break
		}
		if hi <= lo || hi > len(small.keys) || hi-lo > balsweepFreshChunk {
			t.Fatalf("a claim of [%d, %d) on a pool of %d is not a chunk inside it", lo, hi, len(small.keys))
		}
		claimed += hi - lo
	}
	if claimed != len(small.keys) {
		t.Errorf("the claims covered %d keys of %d before the pool said it was spent", claimed, len(small.keys))
	}
	if _, _, ok := small.claim(); ok {
		t.Error("a spent pool answered a claim")
	}
}

// TestBalsweepRenderedKeysAreMakeKeys holds a pool's and a ring's keys to
// what the harness renders for their indices, so that the ranges the
// disjointness test holds apart are the keys the cells write; holds the
// widest index a cell can reach, the last goroutine's last ring key at the
// registered key count, to the key length, so that no render ever truncates;
// and holds rendering into reused space to one allocation, which is what
// lets a setup build a pool of hundreds of thousands of keys inside its
// budget.
func TestBalsweepRenderedKeysAreMakeKeys(t *testing.T) {
	p := harness.Params{Keys: balsweepKeys, KeyLen: balsweepKeyLen}
	check := func(what string, base int, got []string) {
		t.Helper()
		for i, k := range got {
			if want := harness.MakeKey(base+i, p.KeyLen); k != want {
				t.Fatalf("key %d of %s is %q and the harness renders %q", i, what, k, want)
			}
			if len(k) != p.KeyLen {
				t.Fatalf("key %q of %s is %d bytes, not %d", k, what, len(k), p.KeyLen)
			}
		}
	}
	check("the pool", balsweepPoolBase(p), balsweepPoolKeys(p, 1000))
	for _, slot := range []int{0, balsweepProcessors - 1} {
		ring, _ := balsweepRenderKeys(p, balsweepRingBase(p, slot), balsweepChurnRing, nil, nil)
		check("the ring of goroutine "+strconv.Itoa(slot), balsweepRingBase(p, slot), ring)
	}
	if widest := balsweepRingBase(p, balsweepProcessors-1) + balsweepChurnRing; len(harness.MakeKey(widest, p.KeyLen)) != p.KeyLen ||
		harness.MakeKey(widest, p.KeyLen) != "k"+strconv.Itoa(widest)+strings.Repeat("x", p.KeyLen-1-len(strconv.Itoa(widest))) {
		t.Errorf("the widest index %d does not render whole into a key of %d bytes", widest, p.KeyLen)
	}
	if pool := balsweepLargestPool(); pool >= 1<<balsweepRingShift {
		t.Errorf("the pool of %d keys reaches into the first ring's index space, which begins %d above the pool's base", pool, 1<<balsweepRingShift)
	}
	var (
		out []string
		buf []byte
		n   int
	)
	out, buf = balsweepRenderKeys(p, 0, balsweepChurnRing, out, buf)
	allocs := testing.AllocsPerRun(8, func() {
		n++
		out, buf = balsweepRenderKeys(p, n*balsweepChurnRing, balsweepChurnRing, out, buf)
	})
	if allocs != 1 {
		t.Errorf("rendering into reused space allocates %.0f times, and the one allocation is meant to be the keys' bytes", allocs)
	}
}

// TestBalsweepWritersKeepTheirClass drives every write class of the parallel
// cells on a real store, through a pool's end and past a ring's turn, which
// the smoke pass never reaches, and holds every write to the class its row
// claims: an insert or a deadline is of a key the store does not hold, a
// delete of one it does, a churn alternates the two through a window and
// never writes a key it holds or deletes one it does not, and the goroutine
// whose pool is spent says so rather than writing anything. The store's own
// count is held to the writer's after every write.
func TestBalsweepWritersKeepTheirClass(t *testing.T) {
	ctx := context.Background()
	const base, poolSize, ring, window = 16, 2*balsweepFreshChunk + 5, 24, 4
	kp := harness.Params{Keys: base, KeyLen: balsweepKeyLen, ValueLen: balsweepValueLen}
	keys, values := kp.KeySet(), kp.Values()
	for _, write := range []harness.WriteType{harness.Insert, harness.Delete, balsweepTTLChurn, harness.Churn} {
		t.Run(string(write), func(t *testing.T) {
			s, err := balsweepBuild(balsweepConfig{engine: balsweepEngines()[0], expected: base + poolSize, shards: balsweepShards})
			if err != nil {
				t.Fatal(err)
			}
			defer balsweepClose(t, s)
			if err := balsweepPopulate(s, keys, values[0]); err != nil {
				t.Fatal(err)
			}
			w := &balsweepWriter{store: s, write: write, keys: keys, values: values, ttl: time.Hour}
			var pool *balsweepKeyPool
			switch write {
			case harness.Churn:
				w.churn = &balsweepChurn{ring: balsweepPoolKeys(kp, ring), window: window, values: values}
			default:
				pool = &balsweepKeyPool{keys: balsweepPoolKeys(kp, poolSize)}
				w.pool = pool
				if write == harness.Delete {
					if err := balsweepPopulate(s, pool.keys, values[0]); err != nil {
						t.Fatal(err)
					}
				}
			}
			// A fresh-key class is driven one write past its pool, so that
			// the pool's end is reached; the churn is driven three rings
			// round, so that its inserts come back to slots its deletes freed.
			steps := uint64(3 * ring)
			if pool != nil {
				steps = uint64(poolSize + 1)
			}
			for n := range steps {
				if !w.prepare() {
					if pool == nil || int(w.writes) != poolSize {
						t.Fatalf("the pool was spent after %d writes of %d keys", w.writes, poolSize)
					}
					break
				}
				var next string
				switch write {
				case harness.Churn:
					c := w.churn
					switch {
					case c.writes%2 == 1 && c.head-c.tail > window:
						next = c.ring[c.tail%len(c.ring)]
					default:
						next = c.ring[c.head%len(c.ring)]
					}
				default:
					next = pool.keys[w.pos]
				}
				_, present, err := s.Get(ctx, next)
				if err != nil {
					t.Fatal(err)
				}
				deleting := write == harness.Delete || (write == harness.Churn && w.churn.writes%2 == 1 && w.churn.head-w.churn.tail > window)
				if deleting != present {
					t.Fatalf("write %d of the %s class touches %q, which the store holds (%v), and a write of that class %s", n, write, next, present, map[bool]string{true: "deletes", false: "inserts"}[deleting])
				}
				if err := w.do(ctx, 0, n); err != nil {
					t.Fatal(err)
				}
				got, err := s.Len(ctx)
				if err != nil {
					t.Fatal(err)
				}
				lo, hi := balsweepExpectedEntries(harness.Params{Keys: base, Write: write}, poolSize, w.writes, w.live())
				if got < lo || got > hi {
					t.Fatalf("after write %d the store holds %d keys and the writer accounts for between %d and %d", n, got, lo, hi)
				}
			}
			switch write {
			case harness.Churn:
				if w.churn.tail == 0 || w.churn.live() > window+1 || int(w.writes) != 3*ring {
					t.Errorf("the churn made %d writes, deleted %d and holds %d live keys through a window of %d", w.writes, w.churn.tail, w.churn.live(), window)
				}
			default:
				if int(w.writes) != poolSize {
					t.Errorf("the %s writer made %d writes over a pool of %d", write, w.writes, poolSize)
				}
				if w.prepare() {
					t.Errorf("a spent pool let the %s writer prepare another write", write)
				}
			}
		})
	}
}
