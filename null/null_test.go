package null_test

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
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
	for _, err := range s.Scan(ctx, iqkvs.ScanOptions{}) {
		gotErr = err
	}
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

// Every read of the store's contents reports the nothing it holds, and every
// maintenance call succeeds: code that sizes, walks or clears a cache works
// when handed this one.
func TestEveryReadReportsNothing(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	s := null.New()
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	if ok, err := s.Exists(ctx, "k"); ok || err != nil {
		t.Errorf("Exists = %v, %v", ok, err)
	}
	if n, err := s.Len(ctx); n != 0 || err != nil {
		t.Errorf("Len = %d, %v", n, err)
	}
	if n, err := s.Bytes(ctx); n != 0 || err != nil {
		t.Errorf("Bytes = %d, %v", n, err)
	}
	for entry, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		t.Errorf("Scan yielded %q, %v", entry.Key, err)
	}
	for key, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		t.Errorf("Keys yielded %q, %v", key, err)
	}
	if st := s.Stats(); st != (iqkvs.Stats{}) {
		t.Errorf("Stats = %+v", st)
	}
	for name, err := range map[string]error{
		"Delete":     s.Delete(ctx, "k"),
		"DeleteMany": s.DeleteMany(ctx, []string{"a", "b"}),
		"Clear":      s.Clear(ctx),
		"Flush":      s.Flush(ctx),
		"Ping":       s.Ping(ctx),
	} {
		if err != nil {
			t.Errorf("%s failed: %v", name, err)
		}
	}
}

// A scan with options every other store refuses is refused here too, through
// the iterator as everywhere else, rather than yielding nothing and passing.
func TestAnInvalidScanIsRefused(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	s := null.New()
	bad := iqkvs.ScanOptions{Limit: 0}

	var scanErr, keysErr error
	for _, err := range s.Scan(ctx, bad) {
		scanErr = err
	}
	for _, err := range s.Keys(ctx, bad) {
		keysErr = err
	}
	if !errors.Is(scanErr, iqkvs.ErrInvalidArgument) {
		t.Errorf("Scan with no limit yielded %v", scanErr)
	}
	if !errors.Is(keysErr, iqkvs.ErrInvalidArgument) {
		t.Errorf("Keys with no limit yielded %v", keysErr)
	}
}

// This store advertises enumeration and neither an order, a single point in
// time nor a resumable scan, and every driver like that refuses a range, a
// reverse walk, a consistent walk and a cursor. It answered all four with
// nothing, and its scan descriptor said enumeration was ordered and a
// snapshot, so code that asked an unordered store for a range, or handed a
// store a cursor it had not produced, passed against this one and failed
// against the store it stood in for.
func TestAnOrderAPointInTimeOrACursorIsRefused(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	s := null.New()

	d := s.Descriptor()
	if d.Scan.Ordered != d.Capabilities.Has(iqkvs.CapOrderedScan) {
		t.Errorf("the scan descriptor says ordered=%v and the capability set says %v",
			d.Scan.Ordered, d.Capabilities.Has(iqkvs.CapOrderedScan))
	}
	if d.Scan.Snapshot != d.Capabilities.Has(iqkvs.CapConsistentScan) {
		t.Errorf("the scan descriptor says snapshot=%v and the capability set says %v",
			d.Scan.Snapshot, d.Capabilities.Has(iqkvs.CapConsistentScan))
	}
	if d.Scan.Resumable {
		t.Error("the scan descriptor says an enumeration resumes from a cursor, and every cursor is refused")
	}

	for name, o := range map[string]iqkvs.ScanOptions{
		"a reverse walk":    {Direction: iqkvs.Reverse, Limit: 10},
		"a range's start":   {Start: "a", Limit: 10},
		"a range's end":     {End: "z", Limit: 10},
		"a consistent walk": {Consistent: true, Limit: 10},
		"a resumption":      {Cursor: "c", Limit: 10},
	} {
		var scanErr, keysErr error
		for _, err := range s.Scan(ctx, o) {
			scanErr = err
		}
		for _, err := range s.Keys(ctx, o) {
			keysErr = err
		}
		if !errors.Is(scanErr, iqkvs.ErrUnsupported) {
			t.Errorf("Scan answered %s with %v, want it refused as unsupported", name, scanErr)
		}
		if !errors.Is(keysErr, iqkvs.ErrUnsupported) {
			t.Errorf("Keys answered %s with %v, want it refused as unsupported", name, keysErr)
		}
	}

	// An invalid enumeration is still refused as invalid, before anything is
	// said about what it asked for.
	var invalid error
	for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Direction: iqkvs.Reverse}) {
		invalid = err
	}
	if !errors.Is(invalid, iqkvs.ErrInvalidArgument) {
		t.Errorf("an unbounded reverse walk returned %v, want it refused as invalid", invalid)
	}
}
