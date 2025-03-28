package generic

import (
	"math/rand/v2"
	"strconv"
	"testing"
	"time"
	"unsafe"

	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// A shard that shares a cache line with its neighbour makes two goroutines
// working on unrelated keys contend for that line as surely as if they shared a
// lock, which is exactly what sharding exists to prevent. The padding is
// arithmetic, and arithmetic drifts when a field is added, so it is asserted
// rather than trusted.
func TestShardsFitWholeCacheLines(t *testing.T) {
	cases := []struct {
		name string
		size uintptr
	}{
		{"copy-on-write", unsafe.Sizeof(cowShard[string, int]{})},
		{"striped", unsafe.Sizeof(stripedShard[string, int]{})},
	}
	for _, c := range cases {
		if c.size%cacheLine != 0 {
			t.Errorf("a %s shard is %d bytes, which is not a whole number of %d-byte cache lines",
				c.name, c.size, cacheLine)
		}
	}
}

// A shard holds neither K nor V inline, only pointers to the map that does, so
// its size cannot depend on them. If it ever did, the padding above would be
// right for one instantiation and wrong for every other.
func TestShardSizeDoesNotDependOnTheTypes(t *testing.T) {
	if a, b := unsafe.Sizeof(cowShard[string, int]{}), unsafe.Sizeof(cowShard[int64, route]{}); a != b {
		t.Errorf("copy-on-write shards are %d bytes for one pair of types and %d for another", a, b)
	}
	if a, b := unsafe.Sizeof(stripedShard[string, int]{}), unsafe.Sizeof(stripedShard[int64, route]{}); a != b {
		t.Errorf("striped shards are %d bytes for one pair of types and %d for another", a, b)
	}
}

// The read path's atomic pointer must sit on its own cache line. If it shared
// one with the writer's mutex, every write would invalidate that line on every
// core that was reading, and the read path's freedom from shared writes would
// be lost to a neighbour rather than to anything it does itself.
func TestPublishedPointerHasItsOwnCacheLine(t *testing.T) {
	entries := unsafe.Offsetof(cowShard[string, int]{}.entries)
	mu := unsafe.Offsetof(cowShard[string, int]{}.mu)
	if entries/cacheLine == mu/cacheLine {
		t.Errorf("the published pointer at %d and the writer's mutex at %d share a cache line",
			entries, mu)
	}
}

// The counter admission is decided from must equal what the table is actually
// holding, or a bound is kept against a number that has drifted. The two are
// maintained by different code on different paths, which is precisely why this
// is checked rather than assumed.
func TestEntryCountMatchesTheTable(t *testing.T) {
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		t.Run(engine.String(), func(t *testing.T) {
			cfg := Config[int]{Memory: memory.Config{Shards: 4}}
			s := newStore[string, int](cfg, engine)
			t.Cleanup(func() { _ = s.Close() })

			r := rand.New(rand.NewPCG(1, 2))
			for i := range 5000 {
				key := "k" + strconv.Itoa(r.IntN(200))
				switch r.IntN(4) {
				case 0:
					s.Delete(key)
				case 1:
					_, _ = s.Take(key)
				default:
					if err := s.Set(key, i); err != nil {
						t.Fatal(err)
					}
				}
			}

			if got, want := s.occupied.Load(), s.tbl.occupied(); got != want {
				t.Errorf("the store counts %d slots and the table holds %d", got, want)
			}
			if got, want := s.Len(), s.tbl.occupied(); got != want {
				t.Errorf("Len is %d and the table holds %d, with nothing expiring", got, want)
			}
		})
	}
}

// The same invariant with expiry in play, which is where it is easy to lose.
// Slots are given back by the sweeper and by any write that reuses one, and a
// count that took its instruction from what an operation could see instead of
// from what was there would drift in one direction and never come back.
func TestEntryCountMatchesTheTableThroughExpiry(t *testing.T) {
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		t.Run(engine.String(), func(t *testing.T) {
			clock := kvtest.NewClock()
			cfg := Config[int]{Memory: memory.Config{
				Shards:     4,
				Clock:      testClock{clock},
				Expiration: memory.ExpirationConfig{ClockResolution: -1},
			}}
			s := newStore[string, int](cfg, engine)
			t.Cleanup(func() { _ = s.Close() })

			r := rand.New(rand.NewPCG(3, 4))
			for i := range 5000 {
				key := "k" + strconv.Itoa(r.IntN(200))
				switch r.IntN(5) {
				case 0:
					s.Delete(key)
				case 1:
					_, _ = s.Take(key)
				case 2:
					if err := s.SetTTL(key, i, time.Duration(1+r.IntN(50))*time.Millisecond); err != nil {
						t.Fatal(err)
					}
				default:
					if err := s.Set(key, i); err != nil {
						t.Fatal(err)
					}
				}
				if i%500 == 0 {
					clock.Advance(10 * time.Millisecond)
					s.Sweep()
				}
			}

			clock.Advance(time.Hour)
			// Sweeping is budgeted per shard per pass, so reclaiming everything
			// takes as many passes as it takes.
			for range 100 {
				s.Sweep()
			}

			if got, want := s.occupied.Load(), s.tbl.occupied(); got != want {
				t.Errorf("the store counts %d slots and the table holds %d", got, want)
			}
			// Every expiring entry has passed its deadline and every shard has
			// been swept, so what is visible and what is held are the same set:
			// the entries that were written without a time-to-live.
			if got, want := s.Len(), s.tbl.occupied(); got != want {
				t.Errorf("%d entries are visible and %d slots are held, so an expired entry survived every sweep",
					got, want)
			}
			if st := s.Stats(); st.Expired == 0 {
				t.Error("nothing expired, so this test proved nothing about expiry")
			}
		})
	}
}

// testClock lets a controllable clock drive a store from inside the package.
type testClock struct{ c *kvtest.Clock }

func (t testClock) Now() time.Time { return t.c.Now() }
