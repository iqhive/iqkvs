package sqlkvtest

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// item03bCounterGuard is the differential that certifies Increment's single
// statement: over values that are counters, values that nearly are, and
// values that are not, and deltas at the int64 bounds, the store must answer
// exactly as driverutil.ParseCounter and AddChecked do, leave a refused
// value unchanged, and, where the subject reports it, serve every counter
// in the one statement rather than through the composed path.
func item03bCounterGuard(t *testing.T, s Subject) {
	st, _ := s.open(t)
	ctx := t.Context()
	ctr, ok := iqkvs.FeaturesOf(st).Counter()
	if !ok {
		t.Fatal("the store offers no Counter")
	}
	values := make([]string, 0, 64)
	values = append(values,
		"0", "1", "-1", "7", "42", "-0", "007", "+7", " 7", "7 ", "1e3", "1.0", "0x10", "", "-", "abc",
		"\xff", "12\x00", "1\n", "١٢", "9223372036854775807", "9223372036854775808",
		"-9223372036854775808", "-9223372036854775809", "9223372036854775806", "-9223372036854775807",
		"99999999999999999999", "123456789012345678901234", "00", "-00", "--1", "1-",
		"1\r", "1\r\n", "\n1", "-1\n", "1\u2028", "1\x85",
	)
	r := rand.New(rand.NewPCG(5, 23))
	for range 24 {
		// The difference of two non-negative int64s covers both signs and
		// never overflows.
		values = append(values, strconv.FormatInt(r.Int64()-r.Int64(), 10))
	}
	deltas := []int64{0, 1, -1, 42, math.MaxInt64, math.MinInt64, math.MaxInt64 - 1, math.MinInt64 + 1}
	fallbacks := func() int64 {
		if s.Hooks.CounterFallbacks == nil {
			return 0
		}
		return s.Hooks.CounterFallbacks(st)
	}
	for i, value := range values {
		for j, delta := range deltas {
			if i >= 38 && j%3 != 0 {
				continue
			}
			key := fmt.Sprintf("c%02d-%d", i, j)
			if err := st.Set(ctx, key, []byte(value)); err != nil {
				t.Fatal(err)
			}
			want, wantErr := int64(0), error(nil)
			cur, perr := driverutil.ParseCounter([]byte(value))
			switch {
			case perr != nil:
				wantErr = iqkvs.ErrNotAnInteger
			default:
				if want, wantErr = driverutil.AddChecked(cur, delta); wantErr != nil {
					want = 0
				}
			}
			before := fallbacks()
			got, err := ctr.Increment(ctx, key, delta, 0)
			name := fmt.Sprintf("Increment(%q, %d)", value, delta)
			switch {
			case wantErr != nil && !errors.Is(err, wantErr):
				t.Errorf("%s = %d, %v; want %v", name, got, err, wantErr)
			case wantErr == nil && (err != nil || got != want):
				t.Errorf("%s = %d, %v; want %d", name, got, err, want)
			}
			stored := []byte(value)
			if wantErr == nil {
				stored = driverutil.FormatCounter(want)
			}
			if v, ok, err := st.Get(ctx, key); err != nil || !ok || !bytes.Equal(v, stored) {
				t.Errorf("%s left %q, %v, %v; want %q", name, v, ok, err, stored)
			}
			if s.Hooks.CounterFallbacks != nil {
				ran := fallbacks() - before
				if wantErr == nil && ran != 0 {
					t.Errorf("%s: the guarded statement refused a counter it should have served", name)
				}
				if wantErr != nil && ran != 1 {
					t.Errorf("%s: the guarded statement did not refuse a value ParseCounter refuses (fallbacks %d)", name, ran)
				}
			}
		}
	}
}
