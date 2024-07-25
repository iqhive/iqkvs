package loader_test

import (
	"context"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/middleware/loader"
)

// plainStore has the three methods every store has and no descriptor, which
// is a store the constructor accepts like any other.
type plainStore struct{ m map[string][]byte }

func newPlainStore() *plainStore { return &plainStore{m: map[string][]byte{}} }

func (p *plainStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	v, ok := p.m[key]
	return v, ok, nil
}

func (p *plainStore) Set(_ context.Context, key string, value []byte) error {
	p.m[key] = value
	return nil
}

func (p *plainStore) Delete(_ context.Context, key string) error {
	delete(p.m, key)
	return nil
}

// A store and a load function that promise nothing about consistency, and the loader over them promises
// nothing either. It used to raise unknown to eventual, which the rebuild
// refuses as a promise added, so building it over a store with no descriptor
// panicked.
func TestOverStoresThatPromiseNothingItPromisesNothing(t *testing.T) {
	s := loader.Wrap(newPlainStore(), func(context.Context, string) ([]byte, bool, error) { return nil, false, nil })
	t.Cleanup(func() { _ = iqkvs.Close(s) })

	if got := s.Descriptor().Consistency; got != iqkvs.ConsistencyUnknown {
		t.Errorf("over stores that promise nothing it publishes %v", got)
	}
	if err := s.Set(testutil.CleanupContext(t), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if v, found, err := s.Get(testutil.CleanupContext(t), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a read through it = %q, %v, %v", v, found, err)
	}
}
