package emulate_test

import (
	"context"
	"errors"
	"iter"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
)

// scanOnly is a store that can enumerate as a sequence and has no iterator,
// which is the store the emulated iterator is built for. failAfter, when
// positive, makes the sequence fail after that many entries.
type scanOnly struct {
	model     *kvtest.Model
	failAfter int
}

func (s scanOnly) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.model.Get(ctx, key)
}

func (s scanOnly) Set(ctx context.Context, key string, v []byte) error {
	return s.model.Set(ctx, key, v)
}

func (s scanOnly) Delete(ctx context.Context, key string) error { return s.model.Delete(ctx, key) }

var errScanBroke = errors.New("the scan broke")

func (s scanOnly) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	inner := s.model.Scan(ctx, o)
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		n := 0
		for e, err := range inner {
			if s.failAfter > 0 && n == s.failAfter {
				yield(iqkvs.ScanEntry{}, errScanBroke)
				return
			}
			n++
			if !yield(e, err) {
				return
			}
		}
	}
}

func (s scanOnly) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return s.model.Keys(ctx, o)
}

func filled(t *testing.T, failAfter int) scanOnly {
	t.Helper()
	m := kvtest.NewModel(kvtest.NewClock())
	t.Cleanup(func() { _ = m.Close() })
	for _, k := range []string{"a", "b", "c"} {
		if err := m.Set(t.Context(), k, []byte("value-"+k)); err != nil {
			t.Fatal(err)
		}
	}
	return scanOnly{model: m, failAfter: failAfter}
}

// Over a store with only a sequence, the iterator yields what the sequence
// does, in its order, with each entry's value and version, and a closed
// iterator yields nothing more however often it is closed.
func TestTheIteratorIsBuiltOverASequence(t *testing.T) {
	ctx := t.Context()
	s := emulate.Wrap(filled(t, 0))

	it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for it.Next(ctx) {
		keys = append(keys, it.Key())
		if string(it.Value()) != "value-"+it.Key() {
			t.Errorf("%s carries %q", it.Key(), it.Value())
		}
		if it.Version().IsZero() {
			t.Errorf("%s carries no version", it.Key())
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(keys, []string{"a", "b", "c"}) {
		t.Errorf("the iterator yielded %v", keys)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if err := it.Close(); err != nil {
		t.Errorf("a second Close failed: %v", err)
	}
	if it.Next(ctx) {
		t.Error("a closed iterator yielded an entry")
	}
}

// An iterator closed before the end yields nothing more, which is what
// releases the goroutine the pull holds.
func TestAnIteratorClosedEarlyYieldsNothingMore(t *testing.T) {
	ctx := t.Context()
	it, err := emulate.Wrap(filled(t, 0)).NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true})
	if err != nil {
		t.Fatal(err)
	}
	if !it.Next(ctx) {
		t.Fatal("no first entry")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if it.Next(ctx) {
		t.Error("an iterator closed after its first entry yielded another")
	}
}

// Invalid options are refused when the iterator is made, which is what a
// caller choosing an iterator over a sequence chose it for, and a sequence
// that fails part of the way stops the iterator with that failure.
func TestTheIteratorReportsInvalidOptionsAtOnceAndFailuresAsItGoes(t *testing.T) {
	ctx := t.Context()
	if _, err := emulate.Wrap(filled(t, 0)).NewIterator(ctx, iqkvs.ScanOptions{}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("an iterator with no limit was made: %v", err)
	}

	it, err := emulate.Wrap(filled(t, 1)).NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = it.Close() })
	n := 0
	for it.Next(ctx) {
		n++
	}
	if n != 1 || !errors.Is(it.Err(), errScanBroke) {
		t.Errorf("a scan that broke after one entry yielded %d and then %v", n, it.Err())
	}
	if it.Next(ctx) {
		t.Error("an iterator that has failed yielded another entry")
	}
}

// failsOn fails writes to one key, and to no other.
type failsOn struct {
	scanOnly
	key string
	mu  sync.Mutex
}

var errRefused = errors.New("the write was refused")

func (f *failsOn) Set(ctx context.Context, key string, v []byte) error {
	if key == f.key {
		return errRefused
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.scanOnly.Set(ctx, key, v)
}

// A composed batch write that fails for some items reports those items by
// position, marks the batch partial, and has written the rest.
func TestAComposedBatchWriteReportsWhatFailedByPosition(t *testing.T) {
	ctx := t.Context()
	inner := &failsOn{scanOnly: filled(t, 0), key: "y"}
	err := emulate.Wrap(inner).SetMany(ctx, []iqkvs.SetItem{
		{Key: "x", Value: []byte("1")}, {Key: "y", Value: []byte("2")}, {Key: "z", Value: []byte("3")},
	})
	var be *iqkvs.BatchError
	ok := errors.As(err, &be)
	if !ok || !be.Partial || !slices.Equal(be.Indexes, []int{1}) || !errors.Is(be.Err, errRefused) {
		t.Fatalf("the batch returned %#v", err)
	}
	for _, k := range []string{"x", "z"} {
		if _, found, err := inner.Get(ctx, k); err != nil || !found {
			t.Errorf("%s was not written: %v", k, err)
		}
	}

	// An expiry the store underneath cannot honour is refused for that item,
	// and never stored as a permanent value.
	err = emulate.Wrap(inner).SetMany(ctx, []iqkvs.SetItem{{Key: "t", Value: []byte("v"), TTL: time.Minute}})
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("an expiring item over a store without expiry: %v", err)
	}
	if _, found, _ := inner.Get(ctx, "t"); found {
		t.Error("an expiring item was stored without its expiry")
	}
}

// A store with nothing to ask answers a ping, and has no counters.
func TestPingAndStatsOverAStoreWithoutThem(t *testing.T) {
	s := emulate.Wrap(filled(t, 0))
	if err := s.Ping(t.Context()); err != nil {
		t.Errorf("Ping: %v", err)
	}
	if st := s.Stats(); st != (iqkvs.Stats{}) {
		t.Errorf("Stats: %+v", st)
	}
	if s.Emulated() == 0 {
		t.Error("a wrapper over a store with nothing but a scan composes nothing")
	}
}

// slowFirst delays the value "first", so that a batch which writes one key
// from two goroutines at once finishes with it.
type slowFirst struct{ scanOnly }

func (s slowFirst) Set(ctx context.Context, key string, v []byte) error {
	if string(v) == "first" {
		time.Sleep(20 * time.Millisecond)
	}
	return s.scanOnly.Set(ctx, key, v)
}

func TestTheLastItemForARepeatedKeyWins(t *testing.T) {
	ctx := t.Context()
	inner := slowFirst{filled(t, 0)}
	if err := emulate.Wrap(inner).SetMany(ctx, []iqkvs.SetItem{
		{Key: "k", Value: []byte("first")},
		{Key: "other", Value: []byte("x")},
		{Key: "k", Value: []byte("last")},
	}); err != nil {
		t.Fatal(err)
	}
	if v, _, err := inner.Get(ctx, "k"); err != nil || string(v) != "last" {
		t.Errorf("the key holds %q, %v; want the last item given for it", v, err)
	}
}

// refusesValue fails writes of one value, and of no other.
type refusesValue struct{ scanOnly }

func (r refusesValue) Set(ctx context.Context, key string, v []byte) error {
	if string(v) == "refused" {
		return errRefused
	}
	return r.scanOnly.Set(ctx, key, v)
}

func TestARepeatedKeyReportsEachOfItsPositions(t *testing.T) {
	ctx := t.Context()
	inner := refusesValue{filled(t, 0)}
	err := emulate.Wrap(inner).SetMany(ctx, []iqkvs.SetItem{
		{Key: "k", Value: []byte("refused")},
		{Key: "other", Value: []byte("x")},
		{Key: "k", Value: []byte("stored")},
		{Key: "k", Value: []byte("refused")},
	})
	var be *iqkvs.BatchError
	ok := errors.As(err, &be)
	if !ok || !be.Partial || !slices.Equal(be.Indexes, []int{0, 3}) {
		t.Fatalf("the batch returned %#v, want positions 0 and 3 of a partial batch", err)
	}
	if v, _, err := inner.Get(ctx, "k"); err != nil || string(v) != "stored" {
		t.Errorf("the key holds %q, %v; want the last item that was not refused", v, err)
	}
}

// Results are appended, so a caller's earlier results in the buffer survive.
func TestAComposedBatchReadAppendsToTheCallersSlice(t *testing.T) {
	dst := make([]iqkvs.GetResult, 1, 8)
	dst[0].Key = "earlier"
	got, err := emulate.Wrap(filled(t, 0)).GetMany(t.Context(), []string{"a", "b"}, dst)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].Key != "earlier" || got[1].Key != "a" || got[2].Key != "b" {
		t.Errorf("the batch returned %v", got)
	}
}
