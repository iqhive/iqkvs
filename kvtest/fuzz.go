package kvtest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// Fuzz runs a decoded program against a store and against the reference model,
// and fails when they disagree.
//
// This is where most defects in a store are actually found. Hand-written cases
// check the situations somebody thought of; this checks the sequences nobody
// did, and it checks them against an oracle rather than against an expectation,
// so a surprising outcome is caught even when nobody knew what to expect.
//
// The store must accept a controllable clock, or expiry cannot be exercised
// deterministically.
func Fuzz(f *testing.F, factory func(testing.TB, ClockControl) iqkvs.Store) {
	for _, seed := range fuzzSeeds() {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, program []byte) {
		clock := NewClock()
		store := factory(t, clock)
		defer func() {
			if err := iqkvs.Close(store); err != nil {
				t.Errorf("closing the store: %v", err)
			}
		}()

		model := NewModel(clock)
		defer func() { _ = model.Close() }()

		runProgram(t, program, store, model, clock)
	})
}

// fuzzSeeds are starting points that cover the interesting shapes: expiry,
// conditional writes, counters and deletion, so the fuzzer begins from
// sequences that already reach the awkward code rather than discovering it by
// chance.
//
// Every operation is its code, then its key, then its arguments, and that
// includes an advance, whose key is read and not used. Two seeds once left an
// advance's key out and ran as a different program from the one written;
// TestEverySeedRunsTheProgramItWasWrittenAs holds each seed to the operations
// and the clock advance it is written as.
func fuzzSeeds() [][]byte {
	return [][]byte{
		{},
		{opSet, 0, 0, opGet, 0},
		{opSet, 0, 0, opDelete, 0, opGet, 0},
		{opSetTTL, 0, 0, 1, opAdvance, 0, 4, opGet, 0},
		{opCreate, 0, 0, opCreate, 0, 1, opGet, 0},
		{opIncrement, 0, 3, opIncrement, 0, 3, opGet, 0},
		{opSet, 0, 0, opSetTTL, 0, 1, 1, opAdvance, 0, 8, opExists, 0},
		{opSet, 0, 5, opSwap, 0, 6, opGet, 0},
		{opSet, 1, 2, opReplace, 1, 3, opReplace, 2, 3, opGet, 1},
		{opSetTTL, 0, 1, 5, opTouch, 0, 9, opAdvance, 0, 7, opPersist, 0, opAdvance, 0, 20, opGet, 0},
		{opSet, 0, 1, opSet, 1, 2, opGetMany, 0, opDeleteMany, 0, 1, opGetMany, 0, opClear, 0},
	}
}

// The operation codes a fuzz program is made of. Keeping them small and
// contiguous means a random byte string is mostly a valid program, so the
// fuzzer spends its time exploring behaviour rather than being rejected.
const (
	opGet = iota
	opSet
	opDelete
	opSetTTL
	opExists
	opCreate
	opReplace
	opIncrement
	opSwap
	opAdvance
	opTouch
	opPersist
	opGetMany
	opDeleteMany
	opClear
	opCount
)

// runProgram executes the decoded operations against both stores, comparing
// after every one.
//
// Comparing after each operation rather than at the end matters: the first
// divergence is the defect, and everything after it is noise.
func runProgram(t *testing.T, program []byte, store iqkvs.Store, model *Model, clock *Clock) {
	t.Helper()

	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(store)

	// A tiny keyspace, so that collisions, overwrites and deletions of the same
	// key happen constantly instead of by luck.
	keys := []string{"a", "b", "c", "d"}
	values := []string{"", "1", "2", "42", "value", strings.Repeat("x", 100)}

	next := func(pos *int) byte {
		if *pos >= len(program) {
			return 0
		}
		b := program[*pos]
		*pos++
		return b
	}

	const maxOps = 200
	pos := 0
	for ops := 0; pos < len(program) && ops < maxOps; ops++ {
		op := next(&pos) % opCount
		key := keys[int(next(&pos))%len(keys)]

		switch op {
		case opGet:
			compareGet(ctx, t, store, model, key)

		case opSet:
			value := values[int(next(&pos))%len(values)]
			gotErr := store.Set(ctx, key, []byte(value))
			wantErr := model.Set(ctx, key, []byte(value))
			compareErrors(t, "Set", gotErr, wantErr)

		case opDelete:
			compareErrors(t, "Delete", store.Delete(ctx, key), model.Delete(ctx, key))

		case opSetTTL:
			w, ok := f.TTLWriter()
			if !ok {
				continue
			}
			value := values[int(next(&pos))%len(values)]
			ttl := time.Duration(1+int(next(&pos))%16) * time.Second
			compareErrors(t, "SetTTL",
				w.SetTTL(ctx, key, []byte(value), ttl),
				model.SetTTL(ctx, key, []byte(value), ttl))

		case opExists:
			e, ok := f.Exister()
			if !ok {
				continue
			}
			got, gotErr := e.Exists(ctx, key)
			want, wantErr := model.Exists(ctx, key)
			compareErrors(t, "Exists", gotErr, wantErr)
			if gotErr == nil && wantErr == nil && got != want {
				t.Fatalf("Exists(%q) = %v, the model says %v", key, got, want)
			}

		case opCreate, opReplace:
			c, ok := f.ConditionalWriter()
			if !ok {
				continue
			}
			value := values[int(next(&pos))%len(values)]
			var got, want bool
			var gotErr, wantErr error
			switch op {
			case opCreate:
				got, gotErr = c.Create(ctx, key, []byte(value), iqkvs.WriteOptions{})
				want, wantErr = model.Create(ctx, key, []byte(value), iqkvs.WriteOptions{})
			default:
				got, gotErr = c.Replace(ctx, key, []byte(value), iqkvs.WriteOptions{})
				want, wantErr = model.Replace(ctx, key, []byte(value), iqkvs.WriteOptions{})
			}
			compareErrors(t, "conditional write", gotErr, wantErr)
			if gotErr == nil && wantErr == nil && got != want {
				t.Fatalf("a conditional write on %q returned %v, the model says %v", key, got, want)
			}

		case opIncrement:
			c, ok := f.Counter()
			if !ok {
				continue
			}
			// A byte reinterpreted as a signed value, so deltas are negative
			// as often as positive and decrementing is exercised too.
			delta := int64(next(&pos)) - 128
			got, gotErr := c.Increment(ctx, key, delta, 0)
			want, wantErr := model.Increment(ctx, key, delta, 0)
			compareErrors(t, "Increment", gotErr, wantErr)
			if gotErr == nil && wantErr == nil && got != want {
				t.Fatalf("Increment(%q, %d) = %d, the model says %d", key, delta, got, want)
			}

		case opSwap:
			sw, ok := f.Swapper()
			if !ok {
				continue
			}
			value := values[int(next(&pos))%len(values)]
			gotPrev, gotFound, gotErr := sw.Swap(ctx, key, []byte(value), iqkvs.WriteOptions{})
			wantPrev, wantFound, wantErr := model.Swap(ctx, key, []byte(value), iqkvs.WriteOptions{})
			compareErrors(t, "Swap", gotErr, wantErr)
			if gotErr == nil && wantErr == nil {
				if gotFound != wantFound || string(gotPrev) != string(wantPrev) {
					t.Fatalf("Swap(%q) returned (%q, %v), the model says (%q, %v)",
						key, gotPrev, gotFound, wantPrev, wantFound)
				}
			}

		case opAdvance:
			// Advancing the shared clock moves both stores' notion of time
			// together, so expiry is compared rather than raced.
			clock.Advance(time.Duration(next(&pos)) * time.Second)

		case opTouch:
			tc, ok := f.Toucher()
			if !ok {
				continue
			}
			ttl := time.Duration(1+int(next(&pos))%16) * time.Second
			got, gotErr := tc.Touch(ctx, key, ttl)
			want, wantErr := model.Touch(ctx, key, ttl)
			compareErrors(t, "Touch", gotErr, wantErr)
			if gotErr == nil && wantErr == nil && got != want {
				t.Fatalf("Touch(%q) = %v, the model says %v", key, got, want)
			}

		case opPersist:
			p, ok := f.Persister()
			if !ok {
				continue
			}
			got, gotErr := p.Persist(ctx, key)
			want, wantErr := model.Persist(ctx, key)
			compareErrors(t, "Persist", gotErr, wantErr)
			if gotErr == nil && wantErr == nil && got != want {
				t.Fatalf("Persist(%q) = %v, the model says %v", key, got, want)
			}

		case opGetMany:
			br, ok := f.BatchReader()
			if !ok {
				continue
			}
			gotResults, gotErr := br.GetMany(ctx, keys, nil)
			wantResults, wantErr := model.GetMany(ctx, keys, nil)
			compareErrors(t, "GetMany", gotErr, wantErr)
			if gotErr == nil && wantErr == nil {
				compareBatch(t, gotResults, wantResults)
			}

		case opDeleteMany:
			bw, ok := f.BatchWriter()
			if !ok {
				continue
			}
			// Decode the batch once. Reading the program twice would give the
			// two stores different work, and the disagreement that followed
			// would look exactly like a defect in the store. The corpus entry
			// testdata/fuzz/FuzzFakeAgainstModel/4353e4de4980e258 is the input
			// that found this, and is kept so it cannot come back.
			batch := keys[:1+int(next(&pos))%len(keys)]
			compareErrors(t, "DeleteMany",
				bw.DeleteMany(ctx, batch),
				model.DeleteMany(ctx, batch))

		case opClear:
			c, ok := f.Clearer()
			if !ok {
				continue
			}
			compareErrors(t, "Clear", c.Clear(ctx), model.Clear(ctx))
		}

		// The full state after every operation, so the first divergence is the
		// one reported.
		for _, k := range keys {
			compareGet(ctx, t, store, model, k)
		}
	}
}

func compareGet(ctx context.Context, t *testing.T, store iqkvs.Store, model *Model, key string) {
	t.Helper()

	got, gotFound, gotErr := store.Get(ctx, key)
	want, wantFound, wantErr := model.Get(ctx, key)
	compareErrors(t, "Get", gotErr, wantErr)
	if gotErr != nil || wantErr != nil {
		return
	}
	if gotFound != wantFound {
		t.Fatalf("Get(%q) found=%v, the model says %v", key, gotFound, wantFound)
	}
	if gotFound && string(got) != string(want) {
		t.Fatalf("Get(%q) = %q, the model says %q", key, got, want)
	}
}

func compareBatch(t *testing.T, got, want []iqkvs.GetResult) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("a batch returned %d results, the model returned %d", len(got), len(want))
	}
	for i := range got {
		if got[i].Key != want[i].Key {
			t.Fatalf("result %d is for %q, the model says %q", i, got[i].Key, want[i].Key)
		}
		if got[i].Found != want[i].Found {
			t.Fatalf("result %d for %q: found=%v, the model says %v",
				i, got[i].Key, got[i].Found, want[i].Found)
		}
		if got[i].Found && string(got[i].Value) != string(want[i].Value) {
			t.Fatalf("result %d for %q: %q, the model says %q",
				i, got[i].Key, got[i].Value, want[i].Value)
		}
	}
}

// compareErrors requires the two to agree on success or failure, and on the
// sentinel when they fail.
//
// It does not require identical error values: a store may add its own context,
// and demanding that it not would test the wording rather than the behaviour.
func compareErrors(t *testing.T, op string, got, want error) {
	t.Helper()

	if (got == nil) != (want == nil) {
		t.Fatalf("%s returned %v, the model returned %v", op, got, want)
	}
	if got == nil {
		return
	}
	for _, sentinel := range []error{
		iqkvs.ErrInvalidTTL, iqkvs.ErrNotAnInteger, iqkvs.ErrOverflow,
		iqkvs.ErrInvalidArgument, iqkvs.ErrClosed,
	} {
		if errors.Is(want, sentinel) && !errors.Is(got, sentinel) {
			t.Fatalf("%s returned %v; the model returned an error wrapping %v", op, got, sentinel)
		}
	}
}

// UniquePrefix returns a key prefix unique to one test.
//
// Integration tests share a backend, so they must share a keyspace without
// colliding, and must clean up only their own keys. A prefix derived from the
// test's name and a counter does both, and it makes a leftover key traceable to
// the test that left it.
func UniquePrefix(tb testing.TB) string {
	tb.Helper()
	name := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			return r
		default:
			return '-'
		}
	}, tb.Name())
	// The clock alone repeats: two calls on Windows returned the same
	// nanosecond. Thirteen characters of crypto/rand's text, 65 bits, make a
	// repeat within one run as good as impossible.
	return fmt.Sprintf("kvtest-%s-%d-%s-", name, time.Now().UnixNano(), rand.Text()[:13])
}

// AssertAllocs fails when fn allocates more than max times per call.
//
// An allocation on a path designated allocation-free is a discrete event, not a
// measurement, so there is no noise threshold and no tolerance: it either
// happened or it did not.
func AssertAllocs(tb testing.TB, maxAllocs float64, fn func()) {
	tb.Helper()
	got := testing.AllocsPerRun(100, fn)
	if got > maxAllocs {
		tb.Errorf("allocated %.1f times per call, budget is %.1f", got, maxAllocs)
	}
}

// FormatCounter renders a counter in the portable encoding, for tests that need
// to write one directly.
func FormatCounter(v int64) []byte { return []byte(strconv.FormatInt(v, 10)) }
