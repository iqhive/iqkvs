package generic

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// Everything here is written to be used from several goroutines at once, and
// the only way to find out whether it is, is to do it under the race detector
// while the sweeper is also running. The properties checked afterwards are the
// two that a data race here would quietly break: every write that was accepted
// is readable, and the counter admission is decided from still matches what the
// table is holding.
func TestConcurrentUseIsSafe(t *testing.T) {
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		t.Run(engine.String(), func(t *testing.T) {
			clock := kvtest.NewClock()
			cfg := Config[int]{Memory: memory.Config{
				Shards: 8,
				Clock:  testClock{clock},
				Expiration: memory.ExpirationConfig{
					ClockResolution: -1,
					SweepInterval:   time.Millisecond,
					SweepBudget:     4,
				},
			}}
			s := newStore[string, int](cfg, engine)
			t.Cleanup(func() { _ = s.Close() })

			const (
				writers      = 4
				readers      = 4
				perGoroutine = 500
			)

			// Keys that belong to one writer each, so that what each of them
			// wrote is what each of them must be able to read back. Keys shared
			// between writers would only be able to assert that something was
			// there.
			var wg sync.WaitGroup
			for w := range writers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range perGoroutine {
						key := "w" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
						if err := s.Set(key, i); err != nil {
							t.Error(err)
							return
						}
						if i%3 == 0 {
							// An expiring write, so the sweeper has something
							// to reclaim while everybody else is working.
							if err := s.SetTTL("t"+key, i, time.Millisecond); err != nil {
								t.Error(err)
								return
							}
						}
						if i%5 == 0 {
							s.Delete("w" + strconv.Itoa(w) + "-" + strconv.Itoa(i/2))
						}
					}
				}()
			}
			for range readers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range perGoroutine {
						s.Get("w0-" + strconv.Itoa(i))
						for range s.All() {
							break
						}
						s.Len()
						s.Stats()
					}
				}()
			}
			wg.Add(1)
			go

			// A goroutine doing nothing but moving time forward and sweeping,
			// so that reclamation runs concurrently with all of the above
			// rather than only after it.
			func() {
				defer wg.Done()
				for range 200 {
					clock.Advance(time.Millisecond)
					s.Sweep()
				}
			}()
			wg.Wait()

			// Each key is written once and deleted at most once, by its own
			// writer and always after it was written, so what should be there
			// at the end is decided rather than guessed.
			for w := range writers {
				for i := range perGoroutine {
					key := "w" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
					_, ok := s.Get(key)
					if want := !wasDeleted(i, perGoroutine); ok != want {
						t.Fatalf("%s is present=%v, want %v", key, ok, want)
					}
				}
			}

			if got, want := s.occupied.Load(), s.tbl.occupied(); got != want {
				t.Errorf("the store counts %d slots and the table holds %d", got, want)
			}
		})
	}
}

// wasDeleted reports whether a writer's own deletion pass removed key i, which
// it does for i when some later index j had j/2 == i and j%5 == 0.
func wasDeleted(i, n int) bool {
	for _, j := range []int{i * 2, i*2 + 1} {
		if j < n && j%5 == 0 {
			return true
		}
	}
	return false
}
