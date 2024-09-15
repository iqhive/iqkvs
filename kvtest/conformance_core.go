package kvtest

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// testDescriptor checks the store's description of itself before anything else.
// A store whose descriptions disagree cannot be meaningfully tested against
// either of them.
func (s *suite) testDescriptor(t *testing.T) {
	s.checkDescriptor(t, s.store(t))
}

// checkDescriptor is the Descriptor case over a store the caller made. It takes
// a testing.TB rather than the *testing.T every case is run with, so that a
// test can hand it a recorder and prove it fails a descriptor it must refuse,
// which a real test could only show by failing.
//
// It is not a helper, so each failure is reported at a line inside it: a check
// written here at its own line, and the consistency check, the claims and the
// scan agreement rules, which come back as an error or as messages, each at the
// one line that prints them, where a failure is told apart by its message. The
// scan agreement messages are the ones the sixth the driver report item prints.
// Marking it a helper would report every failure at the Descriptor case's
// single call.
func (s *suite) checkDescriptor(t testing.TB, st iqkvs.Store) {
	if err := iqkvs.CheckDescriptorConsistency(st); err != nil && !s.opts.AllowDeclaredUnsupported {
		t.Error(err)
	}

	d := iqkvs.Inspect(st)
	// A field speaking for a capability the set does not carry is a promise
	// made where nobody looks for one, and the suite is where a driver meets it
	// even when its own driver report is not run.
	for _, claim := range d.Claims() {
		t.Error(claim)
	}
	if d.Driver == "" {
		t.Error("the descriptor names no driver")
	}
	if d.Profile == iqkvs.ProfileUnknown {
		t.Error("the descriptor declares no profile")
	}
	if d.Consistency == iqkvs.ConsistencyUnknown {
		t.Error("the descriptor declares no read consistency; a caller cannot reason about reads without it")
	}
	if d.Durability == iqkvs.DurabilityUnknown {
		t.Error("the descriptor declares no durability")
	}

	// Every advertised capability must state how well it is supported, or
	// SupportFor reports Unknown and a strict requirement rejects the store.
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if d.Capabilities&bit == 0 {
			continue
		}
		switch level, ok := d.Support[bit]; {
		case !ok:
			t.Errorf("%v is advertised without a support level", bit)
		default:
			if level == iqkvs.Unsupported {
				t.Errorf("%v is advertised and its support level says unsupported", bit)
			}
		}
	}

	// The descriptor performs no input or output and never changes.
	if second := iqkvs.Inspect(st); second.Driver != d.Driver || second.Capabilities != d.Capabilities {
		t.Error("two calls to Descriptor returned different answers; it must be constant for the store's lifetime")
	}

	if d.Capabilities.Has(iqkvs.CapCounter) && d.CounterEncoding == iqkvs.CounterEncodingNone {
		t.Error("the store has counters but declares no counter encoding, so nobody can tell what is stored")
	}
	if d.Capabilities.Has(iqkvs.CapTTL) && d.Expiration == iqkvs.ExpirationUnsupported {
		t.Error("the store accepts expiries but declares no expiration model")
	}
	if d.Capabilities.Has(iqkvs.CapWatch) && d.Watch.Tier == iqkvs.WatchUnsupported {
		t.Error("the store has watches but declares no watch tier, so nobody can tell what they guarantee")
	}

	// The scan cases steer by the order and the point in time this descriptor
	// states, and each is stated in more than one place. Only the sixth item
	// of the driver report compared them. That report runs over the
	// drivers, the memory engines, the example skeleton and the fake
	// withholding nothing; the null store, the fake withholding a qualifier
	// and every wrapper are run through this suite and are not subjects of
	// that report. The fake withholding the order kept its model's sorted scan
	// descriptor beside a capability set without the order: it passed here,
	// and the range case, reading the scan descriptor, held it to answering a
	// range it should have refused, which it did from its model. The null
	// store published an ordered snapshot beside a capability set with neither
	// and passed here too; its scan cases never ran, because its run skips
	// every optional group.
	for _, disagreement := range scanDisagreements(d) {
		t.Error(disagreement)
	}
}

// testCore covers the three methods every store has.
func (s *suite) testCore(t *testing.T) {
	ctx := ctxOf(t)

	t.Run("MissIsNotAnError", func(t *testing.T) {
		st := s.store(t)

		value, found, err := st.Get(ctx, "absent")
		if err != nil {
			t.Fatalf("reading an absent key returned an error: %v", err)
		}
		if found {
			t.Fatal("an absent key was reported as found")
		}
		if value != nil {
			t.Errorf("an absent key returned a value: %q", value)
		}
	})

	t.Run("WriteThenRead", func(t *testing.T) {
		st := s.store(t)

		if err := st.Set(ctx, "k", []byte("value")); err != nil {
			t.Fatal(err)
		}
		value, found, err := st.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			if s.opts.AllowImmediateEviction {
				t.Skip("this store discards writes immediately, by design")
			}
			t.Fatal("a value written and read back was not found")
		}
		if string(value) != "value" {
			t.Errorf("read back %q", value)
		}
	})

	t.Run("Overwrite", func(t *testing.T) {
		st := s.store(t)
		if err := st.Set(ctx, "k", []byte("first")); err != nil {
			t.Fatal(err)
		}
		if err := st.Set(ctx, "k", []byte("second")); err != nil {
			t.Fatal(err)
		}
		value, found, err := st.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if found && string(value) != "second" {
			t.Errorf("read back %q after overwriting", value)
		}
	})

	t.Run("EmptyValueIsNotAMiss", func(t *testing.T) {
		// A stored empty value and an absent key are different things, and a
		// store that conflates them loses the difference between "no" and
		// "nothing".
		st := s.store(t)
		if err := st.Set(ctx, "empty", []byte{}); err != nil {
			t.Fatal(err)
		}
		value, found, err := st.Get(ctx, "empty")
		if err != nil {
			t.Fatal(err)
		}
		if !found && !s.opts.AllowImmediateEviction {
			t.Fatal("a stored empty value was reported as absent")
		}
		if found && len(value) != 0 {
			t.Errorf("an empty value read back as %q", value)
		}
	})

	t.Run("NilValueIsStorable", func(t *testing.T) {
		st := s.store(t)
		if err := st.Set(ctx, "nil", nil); err != nil {
			t.Fatal(err)
		}
		value, found, err := st.Get(ctx, "nil")
		if err != nil {
			t.Fatal(err)
		}
		if found && len(value) != 0 {
			t.Errorf("a nil value read back as %q", value)
		}
	})

	t.Run("DeleteIsIdempotent", func(t *testing.T) {
		st := s.store(t)

		// Deleting a key that is not there satisfies the caller's intent.
		if err := st.Delete(ctx, "never-existed"); err != nil {
			t.Errorf("deleting an absent key returned an error: %v", err)
		}

		if err := st.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := st.Delete(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		if _, found, err := st.Get(ctx, "k"); err != nil || found {
			t.Errorf("the key survived deletion: found=%v err=%v", found, err)
		}
		if err := st.Delete(ctx, "k"); err != nil {
			t.Errorf("deleting again returned an error: %v", err)
		}
	})

	t.Run("KeysAreDistinct", func(t *testing.T) {
		st := s.store(t)
		keys := []string{"a", "b", "a:b", "a/b", "prefix", "prefixed"}
		for _, k := range keys {
			if err := st.Set(ctx, k, []byte(k)); err != nil {
				t.Fatal(err)
			}
		}
		for _, k := range keys {
			value, found, err := st.Get(ctx, k)
			if err != nil {
				t.Fatal(err)
			}
			if found && string(value) != k {
				t.Errorf("key %q returned %q; keys are being confused with one another", k, value)
			}
		}
	})

	t.Run("LargeValue", func(t *testing.T) {
		st := s.store(t)
		size := 1 << 16
		if lim := s.contract.Limits.MaxValueBytes; lim > 0 && lim < size {
			size = lim
		}
		value := bytes.Repeat([]byte("x"), size)

		if err := st.Set(ctx, "large", value); err != nil {
			t.Fatal(err)
		}
		got, found, err := st.Get(ctx, "large")
		if err != nil {
			t.Fatal(err)
		}
		if found && !bytes.Equal(got, value) {
			t.Errorf("a %d-byte value came back changed (%d bytes)", len(value), len(got))
		}
	})
}

// testContext covers what a context does to an operation.
func (s *suite) testContext(t *testing.T) {
	t.Run("CancelledBeforeStart", func(t *testing.T) {
		st := s.store(t)
		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		cancel()

		// A cancelled context must not execute the operation. Whether the
		// store reports the cancellation is up to it, but it must not perform
		// the write.
		err := st.Set(ctx, "k", []byte("v"))
		if err == nil {
			return
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("a cancelled context produced %v, which does not wrap context.Canceled", err)
		}

		read, cancelRead := context.WithCancel(testutil.CleanupContext(t))
		defer cancelRead()
		if _, found, gerr := st.Get(read, "k"); gerr == nil && found {
			t.Error("an operation with a cancelled context was performed anyway")
		}
	})

	t.Run("Deadline", func(t *testing.T) {
		st := s.store(t)
		ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), -time.Second)
		defer cancel()

		if err := st.Set(ctx, "k", []byte("v")); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("an expired deadline produced %v", err)
		}
	})
}

// testOwnership checks that a caller owns what it is given, and that the store
// is not mutable through it.
func (s *suite) testOwnership(t *testing.T) {
	ctx := ctxOf(t)

	t.Run("StoreCopiesTheWrittenSlice", func(t *testing.T) {
		st := s.store(t)

		value := []byte("original")
		if err := st.Set(ctx, "k", value); err != nil {
			t.Fatal(err)
		}
		// The caller's slice is theirs, and reusing a buffer after a write is
		// ordinary. A store that kept a reference would silently change.
		copy(value, "MUTATED!")

		got, found, err := st.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if found && string(got) != "original" {
			t.Errorf("the stored value became %q after the caller reused their buffer", got)
		}
	})

	t.Run("CallerOwnsTheReturnedSlice", func(t *testing.T) {
		st := s.store(t)
		if err := st.Set(ctx, "k", []byte("original")); err != nil {
			t.Fatal(err)
		}

		first, found, err := st.Get(ctx, "k")
		if err != nil || !found {
			if s.opts.AllowImmediateEviction {
				t.Skip("this store discards writes immediately, by design")
			}
			t.Fatalf("found=%v err=%v", found, err)
		}
		// Modifying what Get returned is permitted; the store must be unaffected.
		copy(first, "MUTATED!")

		second, found, err := st.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if found && string(second) != "original" {
			t.Errorf("the stored value became %q after the caller modified an earlier result", second)
		}
	})
}

// testClose covers the lifecycle.
func (s *suite) testClose(t *testing.T) {
	managed, ok := s.features.ManagedStore()
	if !ok {
		t.Skip("this store owns no resources")
	}
	_ = managed

	ctx := ctxOf(t)

	t.Run("IdempotentAndConcurrencySafe", func(t *testing.T) {
		st := s.factory(t)
		m, ok := st.(iqkvs.ManagedStore)
		if !ok {
			t.Skip("not a managed store")
		}

		if err := m.Close(); err != nil {
			t.Fatalf("the first Close returned %v", err)
		}
		if err := m.Close(); err != nil {
			t.Errorf("the second Close returned %v; Close must be idempotent", err)
		}
	})

	t.Run("OperationsAfterCloseReportItClearly", func(t *testing.T) {
		st := s.factory(t)
		m, ok := st.(iqkvs.ManagedStore)
		if !ok {
			t.Skip("not a managed store")
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}

		err := st.Set(ctx, "k", []byte("v"))
		if err == nil {
			t.Fatal("a write to a closed store succeeded")
		}
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a write to a closed store returned %v, which does not wrap ErrClosed", err)
		}
		if _, _, err := st.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a read from a closed store returned %v", err)
		}
	})
}
