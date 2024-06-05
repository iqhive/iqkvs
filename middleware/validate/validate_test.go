package validate_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/validate"
)

func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return validate.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
	}, kvtest.WithClock(clock))
}

// A store with limits is what this wrapper exists for, so it has to pass the
// suite with them in place.
func TestConformanceWithLimits(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return validate.Wrap(
			kvtest.NewFake(kvtest.FakeOptions{
				Clock:  clock,
				Limits: &iqkvs.Limits{MaxKeyBytes: 250, MaxValueBytes: 1 << 20},
			}),
			validate.MaxKeyBytes(128))
	}, kvtest.WithClock(clock))
}

// A batch limit is the one limit the suite used to make unpassable: its batch
// cases sent four keys and three items whatever the store published, so a
// wrapper obeying its own descriptor was failed for obeying it, and this
// wrapper could not be run under the option it exists to apply. The suite now
// sizes each batch to what is published and decides the limit itself.
func TestConformanceWithABatchLimit(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return validate.Wrap(
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			validate.MaxBatchOps(2))
	}, kvtest.WithClock(clock))
}

func TestLimitsAreEnforcedBeforeTheStoreSeesThem(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	s := validate.Wrap(inner, validate.MaxKeyBytes(10), validate.MaxValueBytes(20))
	ctx := testutil.CleanupContext(t)

	if err := s.Set(ctx, strings.Repeat("k", 11), []byte("v")); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("an oversized key gave %v", err)
	}
	if err := s.Set(ctx, "k", make([]byte, 21)); !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Errorf("an oversized value gave %v", err)
	}
	// The store underneath must not have seen either of them.
	if n, err := inner.Len(ctx); err != nil || n != 0 {
		t.Errorf("the store underneath holds %d entries (%v)", n, err)
	}

	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Errorf("a valid write was refused: %v", err)
	}
}

// The error has to say what was wrong and what the limit is, or the caller
// cannot fix their configuration without reading the source.
func TestErrorsNameTheLimit(t *testing.T) {
	s := validate.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), validate.MaxKeyBytes(10))

	err := s.Set(testutil.CleanupContext(t), strings.Repeat("k", 40), []byte("v"))
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"40", "10"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not mention %q: %v", want, err)
		}
	}
	// It must not contain the key itself: an error travels into logs.
	if strings.Contains(err.Error(), strings.Repeat("k", 40)) {
		t.Errorf("the error contains the key: %v", err)
	}
}

func TestPortableRules(t *testing.T) {
	s := validate.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), validate.Portable())
	ctx := testutil.CleanupContext(t)

	for _, key := range []string{"with space", "with\ttab", "with\nnewline", "", strings.Repeat("k", 251)} {
		if err := s.Set(ctx, key, []byte("v")); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("Set(%q) gave %v", key, err)
		}
	}
	if err := s.Set(ctx, "app:user:42", []byte("v")); err != nil {
		t.Errorf("a portable key was refused: %v", err)
	}
	// Once the portable rules are on, the descriptor must stop advertising the
	// empty key, or a caller checking capabilities would be misled.
	if s.Descriptor().Capabilities.Has(iqkvs.CapEmptyKey) {
		t.Error("the descriptor still advertises the empty key")
	}
}

// A limit looser than the store's own cannot be enforced, and a wrapper that
// accepted it would silently ignore it.
func TestLooserLimitsArePanics(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{Limits: &iqkvs.Limits{MaxKeyBytes: 100}})

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("a limit looser than the store's own was accepted")
		}
		msg, _ := r.(string)
		if !strings.Contains(msg, "100") {
			t.Errorf("the panic does not name the store's limit: %v", r)
		}
	}()
	validate.Wrap(inner, validate.MaxKeyBytes(500))
}

func TestBatchesAreCheckedWhole(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	s := validate.Wrap(inner, validate.MaxKeyBytes(10))
	ctx := testutil.CleanupContext(t)

	err := s.SetMany(ctx, []iqkvs.SetItem{
		{Key: "fine", Value: []byte("v")},
		{Key: strings.Repeat("k", 11), Value: []byte("v")},
	})
	if !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("SetMany gave %v", err)
	}
	// Nothing was written: a batch half applied and then refused is worse than
	// one refused outright.
	if n, err := inner.Len(ctx); err != nil || n != 0 {
		t.Errorf("the store holds %d entries after a refused batch (%v)", n, err)
	}

	// The fake accepts the empty key, so this wrapper does too unless it is
	// told not to. That is the rule: a check invented here would refuse work
	// the backend would have accepted.
	strict := validate.Wrap(inner, validate.RejectEmptyKey())
	if err := strict.SetMany(ctx, make([]iqkvs.SetItem, 2)); !errors.Is(err, iqkvs.ErrInvalidKey) {
		t.Errorf("RejectEmptyKey did not refuse a batch of empty keys: %v", err)
	}
	if err := s.SetMany(ctx, []iqkvs.SetItem{{Key: "", Value: []byte("v")}}); err != nil {
		t.Errorf("the empty key was refused although the store accepts it: %v", err)
	}
}

func TestBatchSizeLimit(t *testing.T) {
	s := validate.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), validate.MaxBatchOps(2))
	ctx := testutil.CleanupContext(t)

	if err := s.DeleteMany(ctx, []string{"a", "b", "c"}); !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("an oversized batch gave %v", err)
	}
	if err := s.DeleteMany(ctx, []string{"a", "b"}); err != nil {
		t.Errorf("a batch within the limit was refused: %v", err)
	}
}

// A transaction is the one place an unchecked write could reach the backend
// through this wrapper.
func TestTransactionsAreChecked(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	s := validate.Wrap(inner, validate.MaxKeyBytes(10))
	ctx := testutil.CleanupContext(t)

	tr, ok := iqkvs.FeaturesOf(s).Transactor()
	if !ok {
		t.Skip("the fake has no transactions")
	}
	err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
		return tx.Set(strings.Repeat("k", 11), []byte("v"), iqkvs.WriteOptions{})
	})
	if !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("a transaction wrote an oversized key: %v", err)
	}
}

func TestExpiryIsChecked(t *testing.T) {
	s := validate.Wrap(kvtest.NewFake(kvtest.FakeOptions{}))
	ctx := testutil.CleanupContext(t)

	if err := s.SetTTL(ctx, "k", []byte("v"), 0); !errors.Is(err, iqkvs.ErrInvalidTTL) {
		t.Errorf("SetTTL with a zero expiry gave %v", err)
	}
	if err := s.SetTTL(ctx, "k", []byte("v"), -time.Second); !errors.Is(err, iqkvs.ErrInvalidTTL) {
		t.Errorf("SetTTL with a negative expiry gave %v", err)
	}
	// A write option's zero expiry means persistent, which is legitimate.
	if _, err := s.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{}); err != nil {
		t.Errorf("Create with no expiry was refused: %v", err)
	}
}

// A request that passes must cost nothing: the wrapper is on every call, and a
// check that allocated would be a per-operation tax for a check that mostly
// finds nothing.
func allocsOf(fn func()) float64 { return testing.AllocsPerRun(200, fn) }

func TestPassingRequestsAllocateNothing(t *testing.T) {
	s := validate.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), validate.MaxKeyBytes(100))
	ctx := testutil.CleanupContext(t)
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	inner := kvtest.NewFake(kvtest.FakeOptions{})
	if err := inner.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	// The comparison is against the store underneath, not against zero: the
	// fake allocates a copy of the value, and this is about what the check
	// adds on top of that.
	before := allocsOf(func() { inner.Get(ctx, "k") }) //nolint:errcheck // the allocation is the property
	after := allocsOf(func() { s.Get(ctx, "k") })      //nolint:errcheck // as above
	if after > before {
		t.Errorf("the check added %v allocations per read", after-before)
	}
}

// FuzzValidate drives the wrapper and the store underneath with the same
// program. The wrapper must refuse exactly what its limits forbid: refusing
// more makes it useless, and refusing less makes it a lie.
func FuzzValidate(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return validate.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
	})
}

// FuzzValidateLimits checks the decision itself, over arbitrary keys and
// values, against the limits it was given.
func FuzzValidateLimits(f *testing.F) {
	f.Add("key", 5, 10, 8)
	f.Add("", 0, 1, 0)
	f.Add(strings.Repeat("k", 300), 250, 4, 250)

	f.Fuzz(func(t *testing.T, key string, valueLen, maxKey, maxValue int) {
		// Keep the generated sizes to something a test can allocate.
		maxKey = clamp(maxKey, 1, 1024)
		maxValue = clamp(maxValue, 1, 1024)
		valueLen = clamp(valueLen, 0, 4096)

		inner := kvtest.NewFake(kvtest.FakeOptions{
			Limits: &iqkvs.Limits{MaxKeyBytes: 4096, MaxValueBytes: 8192},
		})
		s := validate.Wrap(inner, validate.MaxKeyBytes(maxKey), validate.MaxValueBytes(maxValue))

		err := s.Set(testutil.CleanupContext(t), key, make([]byte, valueLen))

		keyTooLong := len(key) > maxKey
		valueTooLong := valueLen > maxValue
		// The fake accepts the empty key, so this wrapper does too.
		switch {
		case keyTooLong && !errors.Is(err, iqkvs.ErrKeyTooLarge):
			t.Fatalf("a %d-byte key passed a %d-byte limit: %v", len(key), maxKey, err)
		case !keyTooLong && valueTooLong && !errors.Is(err, iqkvs.ErrValueTooLarge):
			t.Fatalf("a %d-byte value passed a %d-byte limit: %v", valueLen, maxValue, err)
		case !keyTooLong && !valueTooLong && err != nil:
			t.Fatalf("a request within both limits was refused: %v", err)
		}

		// Whatever the answer, it must never carry the key: an error is
		// printed, and a key can be a secret.
		if err != nil && len(key) > 8 && strings.Contains(err.Error(), key) {
			t.Fatalf("the error contains the key")
		}
	})
}

func clamp(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
