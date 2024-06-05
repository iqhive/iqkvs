package kvtest

import (
	"errors"
	"github.com/iqhive/iqkvs"
	"strconv"
	"testing"
)

//
// What is not honest is accepting the batch and doing part of it, so this asks
// for one of the two and checks the work either way. An indivisible batch is
// the exception: it is one transaction by definition and cannot be split, so
// over the limit it must be refused.
func (s *suite) testBatchLimit(t *testing.T) {
	ctx := ctxOf(t)
	limit := s.desc.Limits.MaxBatchOps
	if limit <= 0 {
		t.Skip("the store publishes no batch limit, so there is none to hold it to")
	}
	if limit > 4096 {
		t.Skipf("the store's batch limit of %d is larger than this case will build", limit)
	}
	st := s.store(t)
	f := iqkvs.FeaturesOf(st)

	keys := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = "limit-" + strconv.Itoa(i)
		}
		return out
	}
	items := func(n int) []iqkvs.SetItem {
		out := make([]iqkvs.SetItem, n)
		for i, k := range keys(n) {
			out[i] = iqkvs.SetItem{Key: k, Value: []byte("v")}
		}
		return out
	}

	if bw, ok := f.BatchWriter(); ok {
		if err := bw.SetMany(ctx, items(limit)); err != nil {
			t.Errorf("a batch of exactly the published limit of %d was refused: %v", limit, err)
		}

		over := items(limit + 1)
		switch err := bw.SetMany(ctx, over); {
		case err == nil:
			// It was not refused, so it was split, and every item must be there.
			for _, it := range over {
				if _, found, gerr := st.Get(ctx, it.Key); gerr != nil || !found {
					t.Errorf("a batch of %d over a published limit of %d was accepted and %q "+
						"is not there: found=%v err=%v", len(over), limit, it.Key, found, gerr)
					break
				}
			}
		case errors.Is(err, iqkvs.ErrInvalidArgument), errors.Is(err, iqkvs.ErrBatchTooLarge):
			// Refused, which is the other honest answer.
		default:
			t.Errorf("a batch over the published limit of %d failed with something other than a "+
				"refusal: %v", limit, err)
		}
	}

	if br, ok := f.BatchReader(); ok {
		results, err := br.GetMany(ctx, keys(limit+1), nil)
		switch {
		case err == nil && len(results) != limit+1:
			t.Errorf("a read of %d keys over a published limit of %d returned %d results, so part "+
				"of the batch was dropped", limit+1, limit, len(results))
		case err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) && !errors.Is(err, iqkvs.ErrBatchTooLarge):
			t.Errorf("a read over the published limit of %d failed with something other than a "+
				"refusal: %v", limit, err)
		}
	}

	if ab, ok := f.AtomicBatcher(); ok {
		// An indivisible batch is one transaction and cannot be split, so this
		// one has no second answer.
		err := ab.AtomicSetMany(ctx, items(limit+1))
		if !errors.Is(err, iqkvs.ErrInvalidArgument) && !errors.Is(err, iqkvs.ErrBatchTooLarge) {
			t.Errorf("an indivisible batch of %d over a published limit of %d: %v",
				limit+1, limit, err)
		}
	}
}

// batchOf returns a batch size that fits what the store publishes, so that a
// case sending a batch of its own choosing is not failing a store for obeying
// its own descriptor.
func (s *suite) batchOf(want int) int {
	if limit := s.desc.Limits.MaxBatchOps; limit > 0 && limit < want {
		return limit
	}
	return want
}
