package memory_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// TestAllocationsPerBalancedWrite holds the Balanced engine to the acceptance requirements's
// budget for a write, at most one allocation: the copy of the value, which the
// store takes so that the caller keeps its slice. A write handed a string needs
// no copy and makes none.
func TestAllocationsPerBalancedWrite(t *testing.T) {
	if raceDetector {
		t.Skip("the race detector's sync.Pool drops a quarter of what it is given, so a pooled write allocates under it by design; go test runs this in the plain build")
	}
	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })

	ctx := testutil.CleanupContext(t)
	value := []byte("a value of moderate length")
	if err := s.Set(ctx, "present", value); err != nil {
		t.Fatal(err)
	}
	// An expiring write starts the reclaimer once; this is that once, so the
	// measurement below is the steady state.
	if err := s.SetTTL(ctx, "expiring", value, time.Hour); err != nil {
		t.Fatal(err)
	}

	t.Run("Overwrite", func(t *testing.T) {
		kvtest.AssertAllocs(t, 1, func() { errSink = s.Set(ctx, "present", value) })
	})

	t.Run("Insert", func(t *testing.T) {
		// Enough keys that every call inserts; a table growing is an
		// allocation shared across the inserts that filled it, which is what
		// the per-call average already charges.
		keys := make([]string, 1024)
		for i := range keys {
			keys[i] = "new/" + strconv.Itoa(i)
		}
		i := 0
		kvtest.AssertAllocs(t, 1, func() {
			errSink = s.Set(ctx, keys[i%len(keys)], value)
			i++
		})
	})

	t.Run("WithAnExpiry", func(t *testing.T) {
		kvtest.AssertAllocs(t, 1, func() { errSink = s.SetTTL(ctx, "expiring", value, time.Hour) })
	})

	t.Run("String", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { errSink = s.SetString(ctx, "present", "a value of moderate length") })
	})

	t.Run("Delete", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { errSink = s.Delete(ctx, "absent") })
	})
}

// TestAllocationsPerBalancedRead holds the Balanced engine's reads to section
// 3's zero. The portable Get on a hit returns bytes the caller owns, and that
// copy is its one allocation by the ownership rule of the portable API contract; the reads that
// exist to be free, and every miss, make none.
func TestAllocationsPerBalancedRead(t *testing.T) {
	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })

	ctx := testutil.CleanupContext(t)
	if err := s.Set(ctx, "present", []byte("a value of moderate length")); err != nil {
		t.Fatal(err)
	}

	t.Run("GetHit", func(t *testing.T) {
		kvtest.AssertAllocs(t, 1, func() { bytesSink, boolSink, errSink = s.Get(ctx, "present") })
	})

	t.Run("GetMiss", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { bytesSink, boolSink, errSink = s.Get(ctx, "absent") })
	})

	t.Run("LoadString", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { stringSink, boolSink = s.LoadString("present") })
	})

	t.Run("AppendValue", func(t *testing.T) {
		buf := make([]byte, 0, 64)
		kvtest.AssertAllocs(t, 0, func() { bytesSink, boolSink = s.AppendValue("present", buf[:0]) })
	})
}
