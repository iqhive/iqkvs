package iqkvs_test

import (
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// Early termination must release iterator ownership even when a consumer
// stops after one entry.
type legacyIteratorOnly struct {
	iqkvs.Store
	fake   *kvtest.Fake
	closed *int
	fail   error
}

func (s legacyIteratorOnly) NewIterator(ctx context.Context, opts iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if s.fail != nil {
		return nil, s.fail
	}
	it, err := s.fake.NewIterator(ctx, opts)
	if err != nil {
		return nil, err
	}
	return legacyTrackedIterator{Iterator: it, closed: s.closed}, nil
}

type legacyTrackedIterator struct {
	iqkvs.Iterator
	closed *int
}

func (it legacyTrackedIterator) Close() error { *it.closed++; return it.Iterator.Close() }

func TestLegacyScannerAdapterOwnsTheIterator(t *testing.T) {
	for _, keysOnly := range []bool{false, true} {
		for _, stopEarly := range []bool{false, true} {
			stopEarly := stopEarly
			{
				fake := kvtest.NewFake(kvtest.FakeOptions{})
				ctx := context.Background()
				for _, key := range []string{"a", "b", "c"} {
					if err := fake.Set(ctx, key, []byte("value")); err != nil {
						t.Fatal(err)
					}
				}
				closed := 0
				store := legacyIteratorOnly{Store: fake, fake: fake, closed: &closed}
				scanner, ok := iqkvs.ScannerOf(iqkvs.FeaturesOf(store))
				if !ok {
					t.Fatal("iterator-only store has no scanner adapter")
				}
				seen := 0
				consume := func(err error) bool {
					if err != nil {
						t.Fatal(err)
					}
					seen++
					return !stopEarly
				}
				if keysOnly {
					scanner.Keys(ctx, iqkvs.ScanOptions{Limit: 3})(func(_ string, err error) bool { return consume(err) })
				} else {
					scanner.Scan(ctx, iqkvs.ScanOptions{Values: true, Limit: 3})(func(entry iqkvs.ScanEntry, err error) bool {
						if err == nil && string(entry.Value) != "value" {
							t.Error("scan lost its requested value")
						}
						return consume(err)
					})
				}
				want := 3
				if stopEarly {
					want = 1
				}
				if seen != want || closed != 1 {
					t.Fatalf("keys=%v early=%v: yielded %d, closed %d", keysOnly, stopEarly, seen, closed)
				}
				if err := fake.Close(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

func TestLegacyScannerAdapterReportsConstructionErrors(t *testing.T) {
	failure := errors.New("iterator construction refused")
	store := legacyIteratorOnly{fail: failure}
	scanner, ok := iqkvs.ScannerOf(iqkvs.FeatureSetOf(store))
	if !ok {
		t.Fatal("adapter missing")
	}
	for _, keysOnly := range []bool{false, true} {
		seen := 0
		consume := func(err error) bool {
			seen++
			if !errors.Is(err, failure) {
				t.Errorf("error=%v", err)
			}
			return true
		}
		if keysOnly {
			scanner.Keys(context.Background(), iqkvs.ScanOptions{Limit: 3})(func(_ string, err error) bool { return consume(err) })
		} else {
			scanner.Scan(context.Background(), iqkvs.ScanOptions{Limit: 3})(func(_ iqkvs.ScanEntry, err error) bool { return consume(err) })
		}
		if seen != 1 {
			t.Fatalf("construction error yielded %d times", seen)
		}
	}
	if _, ok := iqkvs.ScannerOf(iqkvs.FeatureSet{}); ok {
		t.Fatal("empty feature set offers enumeration")
	}
}
