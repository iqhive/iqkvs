package sqlkvtest

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/internal/testutil"
)

// item07Batches holds the batches to their order rules: a key named twice in
// a write is written once with its last item, results come back in the
// caller's order, a batch larger than any one statement is still one
// transaction's worth of keys, and two batches over the same keys in opposite
// orders never deadlock, because every batch sends its keys sorted.
func item07Batches(t *testing.T, s Subject) {
	st, _ := s.open(t)
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	br, _ := f.BatchReader()
	bw, _ := f.BatchWriter()
	if br == nil || bw == nil {
		t.Fatal("the store does not offer batches")
	}
	if err := bw.SetMany(ctx, []iqkvs.SetItem{
		{Key: "b", Value: []byte("1")}, {Key: "a", Value: []byte("2")}, {Key: "b", Value: []byte("3"), TTL: time.Hour},
	}); err != nil {
		t.Fatal(err)
	}
	res, err := br.GetMany(ctx, []string{"b", "missing", "a", "b"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, len(res))
	for i, r := range res {
		got[i] = fmt.Sprintf("%s=%s/%v", r.Key, r.Value, r.Found)
	}
	if want := []string{"b=3/true", "missing=/false", "a=2/true", "b=3/true"}; !slices.Equal(got, want) {
		t.Errorf("GetMany = %q, want %q", got, want)
	}

	const n = 300
	keys := make([]string, n)
	items := make([]iqkvs.SetItem, n)
	for i := range n {
		keys[i] = fmt.Sprintf("k%04d", i)
		items[i] = iqkvs.SetItem{Key: keys[i], Value: []byte(keys[i])}
	}
	reversed := slices.Clone(items)
	slices.Reverse(reversed)
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for w := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				batch := items
				if w == 1 {
					batch = reversed
				}
				if err := bw.SetMany(ctx, batch); err != nil {
					errs[w] = err
					return
				}
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Errorf("two batches over the same keys in opposite orders: %v", err)
		}
	}
	res, err = br.GetMany(ctx, keys, res)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range res {
		if !r.Found || string(r.Value) != keys[i] {
			t.Fatalf("GetMany of %d keys: item %d is %+v", n, i, r)
		}
	}
	if err := bw.DeleteMany(ctx, append(slices.Clone(keys), "a", "a")); err != nil {
		t.Fatal(err)
	}
	res, err = br.GetMany(ctx, append(keys[:3:3], "a", "b"), res)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range res {
		if r.Found != (r.Key == "b") {
			t.Errorf("after DeleteMany, %q found = %v", r.Key, r.Found)
		}
	}
}
