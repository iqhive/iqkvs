package sqlkvtest

import (
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/internal/testutil"
)

// item04Races is item 4: races on absent and lapsed keys at N = 8 and 64:
// Create has one winner, Swap's previous values are a permutation,
// Increment is exact.
//
// Each race starts N goroutines on one key at once. A Swap that lost a value
// to another, or returned one twice, would show as a value missing from or
// repeated in the previous values and the final one; a lapsed key must count
// as absent, so exactly one Swap finds nothing before it.
func item04Races(t *testing.T, s Subject) {
	for _, n := range []int{8, 64} {
		for _, lapsed := range []bool{false, true} {
			name := fmt.Sprintf("N%d/absent", n)
			if lapsed {
				name = fmt.Sprintf("N%d/lapsed", n)
			}
			t.Run(name, func(t *testing.T) { race(t, s, n, lapsed) })
		}
	}
}

// race runs the three races on one store.
func race(t *testing.T, s Subject, n int, lapsed bool) {
	st, clock := s.open(t)
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	cond, _ := f.ConditionalWriter()
	sw, _ := f.Swapper()
	ctr, _ := f.Counter()
	ttlw, _ := f.TTLWriter()
	if cond == nil || sw == nil || ctr == nil || ttlw == nil {
		t.Fatal("the store does not offer Create, Swap, Increment and SetTTL")
	}
	if lapsed {
		for _, k := range []string{"create", "swap", "counter"} {
			if err := ttlw.SetTTL(ctx, k, []byte("100"), time.Second); err != nil {
				t.Fatal(err)
			}
		}
		clock.Advance(2 * time.Second)
	}
	all := func(fn func(i int) error) {
		t.Helper()
		var wg sync.WaitGroup
		errs := make([]error, n)
		start := make(chan struct{})
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[i] = fn(i)
			}()
		}
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("goroutine %d: %v", i, err)
			}
		}
	}

	won := make([]bool, n)
	all(func(i int) (err error) {
		won[i], err = cond.Create(ctx, "create", []byte("c"+strconv.Itoa(i)), iqkvs.WriteOptions{})
		return err
	})
	winners := 0
	for i, w := range won {
		if w {
			winners++
			if v, _, err := st.Get(ctx, "create"); err != nil || string(v) != "c"+strconv.Itoa(i) {
				t.Errorf("Create's winner wrote c%d and the key holds %q, %v", i, v, err)
			}
		}
	}
	if winners != 1 {
		t.Errorf("Create on one key from %d goroutines had %d winners", n, winners)
	}

	prevs := make([][]byte, n)
	found := make([]bool, n)
	all(func(i int) (err error) {
		prevs[i], found[i], err = sw.Swap(ctx, "swap", []byte("s"+strconv.Itoa(i)), iqkvs.WriteOptions{})
		return err
	})
	var seen []string
	absent := 0
	for i := range n {
		if !found[i] {
			absent++
			if prevs[i] != nil {
				t.Errorf("a Swap that found nothing returned %q", prevs[i])
			}
			continue
		}
		seen = append(seen, string(prevs[i]))
	}
	last, ok, err := st.Get(ctx, "swap")
	if err != nil || !ok {
		t.Fatalf("Get after the Swaps: %v, %v", ok, err)
	}
	seen = append(seen, string(last))
	want := make([]string, n)
	for i := range n {
		want[i] = "s" + strconv.Itoa(i)
	}
	slices.Sort(seen)
	slices.Sort(want)
	if absent != 1 || !slices.Equal(seen, want) {
		t.Errorf("%d Swaps found nothing (want 1), and the previous values with the last are %q, want each of %q once",
			absent, seen, want)
	}

	results := make([]int64, n)
	all(func(i int) (err error) {
		results[i], err = ctr.Increment(ctx, "counter", 1, 0)
		return err
	})
	slices.Sort(results)
	for i, r := range results {
		if r != int64(i+1) {
			t.Fatalf("Increment's results from %d goroutines are %v, want 1 to %d once each", n, results, n)
		}
	}
	if v, _, err := st.Get(ctx, "counter"); err != nil || string(v) != strconv.Itoa(n) {
		t.Errorf("the counter after %d Increments holds %q, %v", n, v, err)
	}
}
