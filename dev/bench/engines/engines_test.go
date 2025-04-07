package engines_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/memory"
)

// TestEveryEngineKindIsMeasured protects the property that makes a bake-off a
// bake-off: a candidate that exists in the library and not in the benchmark is
// a candidate the measurements will never rank, and nothing else in the
// repository would notice.
//
// The two role defaults are measured under the names the recorded results
// already use, because renaming them would orphan every number recorded before
// today.
func TestEveryEngineKindIsMeasured(t *testing.T) {
	byDefault := map[memory.EngineKind]string{
		memory.EngineCOW:     "readmostly",
		memory.EngineStriped: "balanced",
	}
	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineDefault {
			continue
		}
		want := "mem-" + kind.String()
		if name, ok := byDefault[kind]; ok {
			want = name
		}
		if _, ok := engines.Lookup(want); !ok {
			t.Errorf("engine kind %s has no adapter; expected one named %q", kind, want)
		}
	}
}

// TestNoAdapterIsMeasuredTwice fails if two factories share a name, which would
// make a cell name ambiguous and let a table render whichever came last.
func TestNoAdapterIsMeasuredTwice(t *testing.T) {
	seen := map[string]bool{}
	for _, f := range engines.All() {
		if seen[f.Name] {
			t.Errorf("two factories are named %q", f.Name)
		}
		seen[f.Name] = true
	}
	if len(seen) < len(memory.EngineKinds()) {
		t.Errorf("%d adapters for %d engine kinds and the outside baselines",
			len(seen), len(memory.EngineKinds()))
	}
}

// TestEveryAdapterSaysWhatItGivesUp keeps the tables honest.
//
// A number in a table is a comparison, and a comparison between engines that
// promise different things is a conclusion nobody can act on. The note is what
// travels beside the number and says which comparison is fair, so an adapter
// without one is a column a reader will misread.
func TestEveryAdapterSaysWhatItGivesUp(t *testing.T) {
	for _, f := range engines.All() {
		e := f.New(64)
		notes := e.Notes()
		e.Close()
		if len(notes) == 0 {
			t.Errorf("%s carries no note saying how it differs from the others", f.Name)
			continue
		}
		for i, n := range notes {
			if !strings.HasSuffix(strings.TrimSpace(n), ".") {
				t.Errorf("%s note %d is not a complete sentence: %q", f.Name, i, n)
			}
		}
	}
}

// TestOnlyTheEvictingEngineIsRankedApart checks the one distinction a class is
// allowed to make.
//
// A class says the engine answers a different question, not that it is slower.
// If a second class appeared for engines that merely behave differently, the
// tables would stop ranking engines that are directly comparable against one
// another, which is the comparison the whole suite exists to make.
func TestOnlyTheEvictingEngineIsRankedApart(t *testing.T) {
	evicting := []string{}
	for _, f := range engines.All() {
		switch f.Class {
		case engines.ClassMap:
		case engines.ClassEvicting:
			evicting = append(evicting, f.Name)
		default:
			t.Errorf("%s is in class %q, which is neither %q nor %q",
				f.Name, f.Class, engines.ClassMap, engines.ClassEvicting)
		}
	}
	want := []string{"mem-" + memory.EngineBounded.String()}
	if !slices.Equal(evicting, want) {
		t.Errorf("the engines ranked apart are %v, expected %v", evicting, want)
	}
	if got := engines.Classes(); !slices.Equal(got, []string{engines.ClassEvicting, engines.ClassMap}) {
		t.Errorf("classes are %v", got)
	}
	if n := len(engines.OfClass(engines.ClassEvicting)) + len(engines.OfClass(engines.ClassMap)); n != len(engines.All()) {
		t.Errorf("the classes hold %d engines and All holds %d", n, len(engines.All()))
	}
	if len(engines.OfClass("")) != len(engines.All()) {
		t.Error("the empty class does not select every engine")
	}
}

// TestEveryAdapterStoresAndReadsBack is the smallest proof that a cell driving
// this adapter is driving a working store rather than measuring a panic that
// has not happened yet. A benchmark is not a test, and an engine that is wired
// wrongly would otherwise be found by a suite that runs for an hour.
func TestEveryAdapterStoresAndReadsBack(t *testing.T) {
	// Enough keys that the evicting engine's bound, which is divided across its
	// shards, is comfortably above the busiest shard's share. A few hundred keys
	// over sixty-four shards is not: the mean is single figures and the busiest
	// shard holds several times it, so that store would evict here and the
	// failure would look like a lost write rather than a cache doing its job.
	const keys = 4096
	for _, f := range engines.All() {
		t.Run(f.Name, func(t *testing.T) {
			e := f.New(keys)
			defer e.Close()

			for i := range keys {
				e.Set(key(i), []byte{byte(i), 'v'})
			}
			for i := range keys {
				v, ok := e.Get(key(i))
				if !ok {
					t.Fatalf("key %d was written and is not there", i)
				}
				if len(v) != 2 || v[0] != byte(i) {
					t.Fatalf("key %d read back %v", i, v)
				}
			}
			if n := e.Len(); n >= 0 && n != keys {
				t.Errorf("Len is %d after %d writes", n, keys)
			}
			e.Delete(key(0))
			if _, ok := e.Get(key(0)); ok {
				t.Error("a deleted key is still there")
			}
		})
	}
}

// TestTheCachePopulationSurvivesItsBound protects the headroom the evicting
// adapter is given.
//
// Its bound is divided across shards, so a bound near the key count evicts
// during the population and every later read is a miss on a key the cell
// believes it wrote. That cell would still produce numbers, and they would be
// the miss path of a cache nobody asked for. The population must survive, and
// so must the spare range that an insert or churn cell writes on top of it,
// which is why the bound is three times the key count and not one.
func TestTheCachePopulationSurvivesItsBound(t *testing.T) {
	const keys = 10_000
	for _, f := range engines.OfClass(engines.ClassEvicting) {
		t.Run(f.Name, func(t *testing.T) {
			e := f.New(keys)
			defer e.Close()

			for i := range 2 * keys {
				e.Set(key(i), []byte("v"))
			}
			missing := 0
			for i := range 2 * keys {
				if _, ok := e.Get(key(i)); !ok {
					missing++
				}
			}
			if missing != 0 {
				t.Errorf("%d of the %d keys a cell would write were discarded", missing, 2*keys)
			}

			// The population is what a cell writes; the bound is above it by
			// design, so nothing here should have been discarded and the store
			// should still be able to say how much it holds.
			if n := e.Len(); n != 2*keys {
				t.Errorf("after %d writes the store holds %d entries", 2*keys, n)
			}
		})
	}
}

// TestTheEvictionPolicyIsOneTheStoreAccepts fails before a suite does.
//
// The store panics on an unknown policy name, so a policy renamed in the
// library would otherwise surface as a panic in the middle of a benchmark run
// that had already been going for an hour.
func TestTheEvictionPolicyIsOneTheStoreAccepts(t *testing.T) {
	f, ok := engines.Lookup("mem-" + memory.EngineBounded.String())
	if !ok {
		t.Fatal("the evicting engine has no adapter")
	}
	// Building it is the check: an unknown policy panics in the constructor.
	f.New(64).Close()

	if !slices.Contains(memory.EvictionPolicies(), "s3fifo") {
		t.Errorf("the adapter names the s3fifo policy and the store accepts %v",
			memory.EvictionPolicies())
	}
}

func key(i int) string {
	var b [8]byte
	n := 0
	for v := i; ; v /= 10 {
		b[n] = byte('0' + v%10)
		n++
		if v < 10 {
			break
		}
	}
	return "k" + string(b[:n])
}
