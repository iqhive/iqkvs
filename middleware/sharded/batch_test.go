package sharded_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/sharded"
)

// batchMember fails the keys it is told to, and names them by their positions
// in the batch it was given, as a driver does. A member with down set fails
// every batch with it and names nothing.
type batchMember struct {
	*kvtest.Fake
	fail map[string]error
	down error
}

func (m *batchMember) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(m) }

func (m *batchMember) each(n int, key func(int) string, do func(int) error) error {
	if m.down != nil {
		return m.down
	}
	var failed []int
	var first error
	for i := range n {
		if err := m.fail[key(i)]; err != nil {
			failed = append(failed, i)
			if first == nil {
				first = err
			}
			continue
		}
		if err := do(i); err != nil {
			return err
		}
	}
	if first == nil {
		return nil
	}
	return &iqkvs.BatchError{Indexes: failed, Partial: len(failed) < n, Err: first}
}

func (m *batchMember) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return m.each(len(items), func(i int) string { return items[i].Key },
		func(i int) error { return m.Set(ctx, items[i].Key, items[i].Value) })
}

func (m *batchMember) DeleteMany(ctx context.Context, keys []string) error {
	return m.each(len(keys), func(i int) string { return keys[i] },
		func(i int) error { return m.Delete(ctx, keys[i]) })
}

func (m *batchMember) DeletePrefix(context.Context, string) error { return m.down }

func batchPair(t *testing.T) (*sharded.Store, [2]*batchMember) {
	t.Helper()
	var members [2]*batchMember
	for i := range members {
		members[i] = &batchMember{Fake: kvtest.NewFake(kvtest.FakeOptions{}), fail: map[string]error{}}
	}
	s := sharded.New([]iqkvs.Store{members[0], members[1]})
	t.Cleanup(func() { _ = s.Close() })
	return s, members
}

func keyOn(s *sharded.Store, prefix string, member int) string {
	for i := 0; ; i++ {
		if k := prefix + strconv.Itoa(i); s.MemberFor(k) == member {
			return k
		}
	}
}

var (
	errRefused = &iqkvs.OpError{Operation: iqkvs.OpSetMany, Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable}
	errLost    = &iqkvs.OpError{Operation: iqkvs.OpSetMany, Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryUnsafe, Ambiguous: true, Err: iqkvs.ErrTimeout}
)

// TestAFailedBatchNamesTheCallersPositions is asked of both batch writes. The
// members name positions in the part they were sent, and those were handed
// back as they were, so a caller retried an item that was stored and lost the
// one that was not; and a member that failed whole beside one that succeeded
// was not reported as partial, so the retry wrapper sent the batch again.
func TestAFailedBatchNamesTheCallersPositions(t *testing.T) {
	type prepare func(m [2]*batchMember, keys []string)
	for name, c := range map[string]struct {
		prepare   prepare
		indexes   []int
		partial   bool
		ambiguous bool
	}{
		"one item": {func(m [2]*batchMember, keys []string) {
			m[1].fail[keys[3]] = errRefused
		}, []int{3}, true, false},
		"an item on each member": {func(m [2]*batchMember, keys []string) {
			m[0].fail[keys[2]], m[1].fail[keys[1]] = errRefused, errLost
		}, []int{1, 2}, true, true},
		"a member that names nothing": {func(m [2]*batchMember, _ []string) {
			m[1].down = errRefused
		}, []int{1, 3}, true, false},
		"every item, one of them ambiguous": {func(m [2]*batchMember, _ []string) {
			m[0].down, m[1].down = errRefused, errLost
		}, []int{0, 1, 2, 3}, false, true},
	} {
		for _, op := range []string{"SetMany", "DeleteMany"} {
			t.Run(name+"/"+op, func(t *testing.T) {
				s, members := batchPair(t)
				keys := []string{keyOn(s, "a", 0), keyOn(s, "b", 1), keyOn(s, "c", 0), keyOn(s, "d", 1)}
				c.prepare(members, keys)

				var err error
				if op == "SetMany" {
					items := make([]iqkvs.SetItem, len(keys))
					for i, k := range keys {
						items[i] = iqkvs.SetItem{Key: k, Value: []byte("v")}
					}
					err = s.SetMany(t.Context(), items)
				} else {
					err = s.DeleteMany(t.Context(), keys)
				}

				var batch *iqkvs.BatchError
				ok := errors.As(err, &batch)
				if !ok {
					t.Fatalf("returned %v, want a BatchError", err)
				}
				if !slices.Equal(batch.Indexes, c.indexes) || batch.Partial != c.partial {
					t.Errorf("Indexes=%v Partial=%v, want %v and %v", batch.Indexes, batch.Partial, c.indexes, c.partial)
				}
				if iqkvs.IsAmbiguous(err) != c.ambiguous {
					t.Errorf("IsAmbiguous is %v, want %v", !c.ambiguous, c.ambiguous)
				}
			})
		}
	}
}

func TestAnAmbiguousMemberIsNotHiddenInAFanOut(t *testing.T) {
	s, members := batchPair(t)
	members[0].down, members[1].down = errRefused, errLost
	if err := s.DeletePrefix(t.Context(), "a"); !iqkvs.IsAmbiguous(err) {
		t.Errorf("a member that may have applied the delete is hidden: %v", err)
	}
}
