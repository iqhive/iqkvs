package null_test

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/null"
)

// The null store must satisfy the whole contract, because the point of it is
// that code written against a real store works when handed this one.
func TestConformance(t *testing.T) {
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return null.New()
	}, kvtest.AllowImmediateEviction())
}

func TestWritesDisappear(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	s := null.New()

	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("a write reported failure: %v", err)
	}
	value, found, err := s.Get(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if found || value != nil {
		t.Errorf("a value survived: %q found=%v", value, found)
	}
}

// A caller who requires that nothing be discarded must be turned away, because
// this store discards everything.
func TestRequiringNoEvictionRejectsIt(t *testing.T) {
	err := iqkvs.Require(null.New(), iqkvs.Requirements{NoEviction: true})
	if err == nil {
		t.Fatal("a store that discards every write satisfied a no-eviction requirement")
	}
}

// Substituting this store must not let a bug through that every other store
// would reject.
func TestInvalidArgumentsAreStillRejected(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	s := null.New()

	if err := s.SetTTL(ctx, "k", []byte("v"), 0); !errors.Is(err, iqkvs.ErrInvalidTTL) {
		t.Errorf("a zero expiry returned %v", err)
	}
	if err := s.SetTTL(ctx, "k", []byte("v"), -time.Second); !errors.Is(err, iqkvs.ErrInvalidTTL) {
		t.Errorf("a negative expiry returned %v", err)
	}

	var gotErr error

	advance, finish := sequtil.Pull2(s.Scan(ctx, iqkvs.ScanOptions{}))
	defer finish()
	for {
		_, nextValue, available := advance()
		if !available {
			break
		}
		err := nextValue
		{
			gotErr = err
		}
	}
	finish()

	if !errors.Is(gotErr, iqkvs.ErrInvalidArgument) {
		t.Errorf("an unbounded scan returned %v", gotErr)
	}
}

func TestBatchReportsEveryKeyAbsent(t *testing.T) {
	results, err := null.New().GetMany(testutil.CleanupContext(t), []string{"a", "b"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("got %d results", len(results))
	}
	for i, r := range results {
		if r.Found {
			t.Errorf("result %d was found", i)
		}
	}
}
