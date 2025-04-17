package sqlkvtest

import (
	"bytes"
	"errors"
	"runtime/debug"
	"testing"

	"github.com/iqhive/iqkvs"
)

// item23Limit is item 23's point part: a value of exactly the
// published limit is written by Set and read back by Get, which on SQLite are
// the writer and a reader, and a value one byte longer is refused before
// anything is sent, definitely, and is not stored.
//
// A published limit a connection cannot hold is the defect this exists for:
// ncruces panicked on a value well inside the limit the design first
// published, and nothing that wrote a smaller value would have shown it.
func item23Limit(t *testing.T, s Subject) {
	st, _ := s.open(t)
	limit := iqkvs.Inspect(st).Limits.MaxValueBytes
	if s.Hooks.MaxValue != nil {
		limit = s.Hooks.MaxValue(st)
	}
	if limit <= 0 {
		t.Skip("item 23: the store publishes no value limit")
	}
	ctx := t.Context()
	if err := st.Set(ctx, "item23", limitValue(limit, 0x5a)); err != nil {
		t.Fatalf("writing a value of exactly the limit, %d bytes: %v", limit, err)
	}
	release()
	got, found, err := st.Get(ctx, "item23")
	if err != nil || !found {
		t.Fatalf("reading a value of exactly the limit back: found=%v err=%v", found, err)
	}
	if !isLimitValue(got, limit, 0x5a) {
		t.Fatalf("a value of exactly the limit came back changed: %d bytes", len(got))
	}
	release()

	err = st.Set(ctx, "item23+1", append(limitValue(limit, 0x5a), 0))
	switch {
	case !errors.Is(err, iqkvs.ErrValueTooLarge):
		t.Errorf("a value one byte past the limit: %v", err)
	case iqkvs.IsAmbiguous(err):
		t.Error("a value refused before sending is reported ambiguous")
	}
	if _, found, err := st.Get(ctx, "item23+1"); err != nil || found {
		t.Errorf("the refused value: found=%v err=%v", found, err)
	}
	release()
	CheckInvariants(t, s, st)
}

// limitValue is a value of n bytes that item 23 writes at the published
// limit: b throughout but for three marks, at the start, the middle and the
// end, that show a value cut short, shifted or spliced from two. Its capacity
// is a byte more than its length, so that the value one byte past the limit
// is this one with a byte appended rather than a second copy of it.
func limitValue(n int, b byte) []byte {
	v := make([]byte, n, n+1)
	if n == 0 {
		return v
	}
	v[0] = b
	for filled := 1; filled < n; filled *= 2 {
		copy(v[filled:], v[:filled])
	}
	v[0], v[n/2], v[n-1] = 0, 0xff, 1
	return v
}

// isLimitValue reports whether got is limitValue(n, b), without building a
// second value of the limit to compare it with.
func isLimitValue(got []byte, n int, b byte) bool {
	switch {
	case len(got) != n:
		return false
	case n < 3:
		return bytes.Equal(got, limitValue(n, b))
	case got[0] != 0 || got[n/2] != 0xff || got[n-1] != 1:
		return false
	}
	return allOf(got[1:n/2], b) && allOf(got[n/2+1:n-1], b)
}

// allOf reports whether every byte of p is b. It compares a window at a time,
// so that a race build checks each window as one access rather than each byte
// as its own.
func allOf(p []byte, b byte) bool {
	window := bytes.Repeat([]byte{b}, min(len(p), 64<<10))
	for len(p) > 0 {
		k := min(len(p), len(window))
		if !bytes.Equal(p[:k], window[:k]) {
			return false
		}
		p = p[k:]
	}
	return true
}

// release collects the values of the limit a step of item 23 has finished
// with, and returns their pages to the operating system, before the next step
// builds or reads more, so that the process holds what one step needs rather
// than what the collector has not reached yet. At PostgreSQL's 64 MiB a value
// a step's values and the driver's copies of them come to hundreds of
// megabytes, and a race build keeps much of the detector's shadow of the
// memory a test binary has touched for the rest of its run, so what the item
// held at once set the peak of each SQL integration binary.
func release() { debug.FreeOSMemory() }
