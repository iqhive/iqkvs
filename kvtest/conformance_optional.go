package kvtest

import (
	"bytes"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
)

func (s *suite) testTTL(t *testing.T) {
	ctx := ctxOf(t)
	ttl := s.contract.TTLFor(time.Minute)

	t.Run("ZeroIsRejected", func(t *testing.T) {
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).TTLWriter()

		// Zero is refused rather than treated as "no expiry". Backends
		// disagreed about what it meant, and the disagreement was silent.
		err := w.SetTTL(ctx, "k", []byte("v"), 0)
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("SetTTL with a zero duration returned %v, want ErrInvalidTTL", err)
		}
		if err := w.SetTTL(ctx, "k", []byte("v"), -time.Second); !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("SetTTL with a negative duration returned %v", err)
		}
	})

	t.Run("ValueExpires", func(t *testing.T) {
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).TTLWriter()

		if err := w.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
			t.Fatal(err)
		}
		if _, found, err := st.Get(ctx, "k"); err != nil || !found {
			t.Fatalf("the value was gone before its expiry: found=%v err=%v", found, err)
		}

		s.advance(t, ttl+s.contract.ExpiryWait())
		if _, found, err := st.Get(ctx, "k"); err != nil || found {
			t.Errorf("the value survived its expiry: found=%v err=%v", found, err)
		}
	})

	t.Run("ExpiryNeverArrivesEarly", func(t *testing.T) {
		// Rounding is always up. A key that vanishes before the caller asked is
		// data loss; one that lingers is only untidiness.
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).TTLWriter()

		long := s.contract.TTLFor(time.Hour)
		if err := w.SetTTL(ctx, "k", []byte("v"), long); err != nil {
			t.Fatal(err)
		}
		s.advance(t, long/2)
		if _, found, err := st.Get(ctx, "k"); err != nil || !found {
			t.Errorf("the value disappeared halfway through its expiry: found=%v err=%v", found, err)
		}
	})

	t.Run("PersistentWriteClearsAnExpiry", func(t *testing.T) {
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).TTLWriter()

		if err := w.SetTTL(ctx, "k", []byte("temporary"), ttl); err != nil {
			t.Fatal(err)
		}
		// An ordinary write means "this value, no expiry". Keeping the old one
		// would make a temporary key permanent by accident, which is a leak
		// nobody notices for months.
		if err := st.Set(ctx, "k", []byte("permanent")); err != nil {
			t.Fatal(err)
		}
		s.advance(t, ttl+s.contract.ExpiryWait())

		value, found, err := st.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			t.Fatal("a persistent write did not clear the earlier expiry")
		}
		if string(value) != "permanent" {
			t.Errorf("read back %q", value)
		}
	})

	t.Run("ExpiryReplacesTheValueAndTheExpiry", func(t *testing.T) {
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).TTLWriter()

		short := s.contract.TTLFor(time.Minute)
		if err := w.SetTTL(ctx, "k", []byte("first"), short); err != nil {
			t.Fatal(err)
		}
		long := short * 10
		if err := w.SetTTL(ctx, "k", []byte("second"), long); err != nil {
			t.Fatal(err)
		}

		s.advance(t, short+s.contract.ExpiryWait())
		value, found, err := st.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			t.Fatal("the second write's longer expiry was not applied")
		}
		if string(value) != "second" {
			t.Errorf("read back %q", value)
		}
	})

	f := s.features
	if toucher, ok := f.Toucher(); ok {
		t.Run("Touch", func(t *testing.T) {
			st := s.store(t)
			tc, _ := iqkvs.FeaturesOf(st).Toucher()
			w, _ := iqkvs.FeaturesOf(st).TTLWriter()

			if found, err := tc.Touch(ctx, "absent", ttl); err != nil || found {
				t.Errorf("touching an absent key: found=%v err=%v; a miss is not an error", found, err)
			}
			if err := w.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
				t.Fatal(err)
			}
			s.advance(t, ttl/2)
			if found, err := tc.Touch(ctx, "k", ttl); err != nil || !found {
				t.Fatalf("Touch: found=%v err=%v", found, err)
			}
			s.advance(t, ttl*3/4)
			if _, found, err := st.Get(ctx, "k"); err != nil || !found {
				t.Errorf("the key expired despite being touched: found=%v err=%v", found, err)
			}
		})
		_ = toucher
	}

	if _, ok := f.Persister(); ok {
		t.Run("Persist", func(t *testing.T) {
			st := s.store(t)
			p, _ := iqkvs.FeaturesOf(st).Persister()
			w, _ := iqkvs.FeaturesOf(st).TTLWriter()

			if found, err := p.Persist(ctx, "absent"); err != nil || found {
				t.Errorf("persisting an absent key: found=%v err=%v", found, err)
			}
			if err := w.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
				t.Fatal(err)
			}
			if found, err := p.Persist(ctx, "k"); err != nil || !found {
				t.Fatalf("Persist: found=%v err=%v", found, err)
			}
			s.advance(t, ttl+s.contract.ExpiryWait())
			if _, found, err := st.Get(ctx, "k"); err != nil || !found {
				t.Errorf("a persisted key expired anyway: found=%v err=%v", found, err)
			}
		})
	}

	if _, ok := f.ExpirationReader(); ok {
		t.Run("ExpirationReporting", func(t *testing.T) {
			st := s.store(t)
			r, _ := iqkvs.FeaturesOf(st).ExpirationReader()
			w, _ := iqkvs.FeaturesOf(st).TTLWriter()

			// Three distinct states, rather than magic negative durations.
			info, err := r.Expiration(ctx, "absent")
			if err != nil {
				t.Fatal(err)
			}
			if info.State != iqkvs.ExpirationMissing {
				t.Errorf("an absent key reported %v", info.State)
			}

			if serr := st.Set(ctx, "persistent", []byte("v")); serr != nil {
				t.Fatal(serr)
			}
			if s.opts.DefaultExpiry == 0 || s.checkDefaultExpiry(t, st, r, "persistent") {
				info, err = r.Expiration(ctx, "persistent")
				if err != nil {
					t.Fatal(err)
				}
				if info.State != iqkvs.ExpirationPersistent {
					t.Errorf("a key without an expiry reported %v", info.State)
				}
			}

			if serr := w.SetTTL(ctx, "expiring", []byte("v"), ttl); serr != nil {
				t.Fatal(serr)
			}
			info, err = r.Expiration(ctx, "expiring")
			if err != nil {
				t.Fatal(err)
			}
			if info.State != iqkvs.ExpirationScheduled {
				t.Fatalf("an expiring key reported %v", info.State)
			}
			if info.Remaining <= 0 || info.Remaining > ttl+s.contract.ExpiryWait() {
				t.Errorf("Remaining = %v for an expiry of %v", info.Remaining, ttl)
			}
		})
	}

	if _, ok := f.GetToucher(); ok {
		t.Run("GetAndTouch", func(t *testing.T) {
			st := s.store(t)
			gt, _ := iqkvs.FeaturesOf(st).GetToucher()
			w, _ := iqkvs.FeaturesOf(st).TTLWriter()

			if _, found, err := gt.GetAndTouch(ctx, "absent", ttl); err != nil || found {
				t.Errorf("an absent key: found=%v err=%v", found, err)
			}
			if err := w.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
				t.Fatal(err)
			}
			s.advance(t, ttl/2)
			value, found, err := gt.GetAndTouch(ctx, "k", ttl)
			if err != nil || !found {
				t.Fatalf("found=%v err=%v", found, err)
			}
			if string(value) != "v" {
				t.Errorf("read back %q", value)
			}
			s.advance(t, ttl*3/4)
			if _, found, err := st.Get(ctx, "k"); err != nil || !found {
				t.Errorf("the key expired despite being touched: found=%v err=%v", found, err)
			}
		})
	}
}

func (s *suite) testExists(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	e, _ := iqkvs.FeaturesOf(st).Exister()

	if ok, err := e.Exists(ctx, "absent"); err != nil || ok {
		t.Errorf("an absent key: exists=%v err=%v", ok, err)
	}
	if err := st.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if ok, err := e.Exists(ctx, "k"); err != nil || !ok {
		t.Errorf("a present key: exists=%v err=%v", ok, err)
	}

	// A stored empty value exists. Reporting otherwise conflates "no" with
	// "nothing".
	if err := st.Set(ctx, "empty", []byte{}); err != nil {
		t.Fatal(err)
	}
	if ok, err := e.Exists(ctx, "empty"); err != nil || !ok {
		t.Errorf("a stored empty value: exists=%v err=%v", ok, err)
	}

	if err := st.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if ok, err := e.Exists(ctx, "k"); err != nil || ok {
		t.Errorf("a deleted key: exists=%v err=%v", ok, err)
	}
}

func (s *suite) testConditional(t *testing.T) {
	ctx := ctxOf(t)

	t.Run("Create", func(t *testing.T) {
		st := s.store(t)
		c, _ := iqkvs.FeaturesOf(st).ConditionalWriter()

		created, err := c.Create(ctx, "k", []byte("first"), iqkvs.WriteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !created {
			t.Fatal("creating an absent key did not happen")
		}

		// A condition that does not hold is an outcome, not a failure.
		created, err = c.Create(ctx, "k", []byte("second"), iqkvs.WriteOptions{})
		if err != nil {
			t.Fatalf("a false condition returned an error: %v", err)
		}
		if created {
			t.Error("creating an existing key succeeded")
		}
		if value, _, _ := st.Get(ctx, "k"); string(value) != "first" {
			t.Errorf("the value became %q; a refused create must not write", value)
		}
	})

	t.Run("Replace", func(t *testing.T) {
		st := s.store(t)
		c, _ := iqkvs.FeaturesOf(st).ConditionalWriter()

		replaced, err := c.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
		if err != nil {
			t.Fatalf("a false condition returned an error: %v", err)
		}
		if replaced {
			t.Error("replacing an absent key succeeded")
		}
		if _, found, _ := st.Get(ctx, "k"); found {
			t.Error("a refused replace created the key")
		}

		if err := st.Set(ctx, "k", []byte("first")); err != nil {
			t.Fatal(err)
		}
		replaced, err = c.Replace(ctx, "k", []byte("second"), iqkvs.WriteOptions{})
		if err != nil || !replaced {
			t.Fatalf("replaced=%v err=%v", replaced, err)
		}
		if value, _, _ := st.Get(ctx, "k"); string(value) != "second" {
			t.Errorf("read back %q", value)
		}
	})

	if s.desc.Capabilities.Has(iqkvs.CapTTL) {
		t.Run("PreserveTTL", func(t *testing.T) {
			st := s.store(t)
			c, _ := iqkvs.FeaturesOf(st).ConditionalWriter()
			w, _ := iqkvs.FeaturesOf(st).TTLWriter()
			ttl := s.contract.TTLFor(time.Minute)

			if err := w.SetTTL(ctx, "k", []byte("first"), ttl); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Replace(ctx, "k", []byte("second"), iqkvs.WriteOptions{PreserveTTL: true}); err != nil {
				t.Fatal(err)
			}
			s.advance(t, ttl+s.contract.ExpiryWait())
			if _, found, err := st.Get(ctx, "k"); err != nil || found {
				t.Errorf("PreserveTTL did not keep the original expiry: found=%v err=%v", found, err)
			}
		})
	}
}

func (s *suite) testVersion(t *testing.T) {
	ctx := ctxOf(t)
	f := s.features

	vr, hasVR := f.VersionedReader()
	cas, hasCAS := f.CompareAndSwapper()
	_, _ = vr, cas

	if hasVR {
		t.Run("VersionsChangeWithTheValue", func(t *testing.T) {
			st := s.store(t)
			r, _ := iqkvs.FeaturesOf(st).VersionedReader()

			if _, found, err := r.GetVersioned(ctx, "absent"); err != nil || found {
				t.Errorf("an absent key: found=%v err=%v", found, err)
			}

			if err := st.Set(ctx, "k", []byte("first")); err != nil {
				t.Fatal(err)
			}
			first, found, err := r.GetVersioned(ctx, "k")
			if err != nil || !found {
				t.Fatalf("found=%v err=%v", found, err)
			}
			if first.Version.IsZero() {
				t.Error("an existing key reported the zero version, which must never denote an existing key")
			}

			if err := st.Set(ctx, "k", []byte("second")); err != nil {
				t.Fatal(err)
			}
			second, _, err := r.GetVersioned(ctx, "k")
			if err != nil {
				t.Fatal(err)
			}
			if first.Version.Equal(second.Version) {
				t.Error("the version did not change when the value did")
			}
		})
	}

	if hasCAS && hasVR {
		t.Run("CompareAndSwap", func(t *testing.T) {
			st := s.store(t)
			ff := iqkvs.FeaturesOf(st)
			r, _ := ff.VersionedReader()
			c, _ := ff.CompareAndSwapper()

			if err := st.Set(ctx, "k", []byte("first")); err != nil {
				t.Fatal(err)
			}
			vv, _, err := r.GetVersioned(ctx, "k")
			if err != nil {
				t.Fatal(err)
			}

			swapped, next, err := c.CompareAndSwap(ctx, "k", vv.Version, []byte("second"), iqkvs.WriteOptions{})
			if err != nil || !swapped {
				t.Fatalf("swapped=%v err=%v", swapped, err)
			}
			if next.IsZero() {
				t.Error("a successful swap returned the zero version")
			}

			// The stale version must no longer match, or the whole mechanism
			// gives no protection at all.
			swapped, _, err = c.CompareAndSwap(ctx, "k", vv.Version, []byte("third"), iqkvs.WriteOptions{})
			if err != nil {
				t.Fatalf("a stale version returned an error: %v", err)
			}
			if swapped {
				t.Error("a stale version was accepted; concurrent changes would be silently overwritten")
			}
			if value, _, _ := st.Get(ctx, "k"); string(value) != "second" {
				t.Errorf("the value became %q after a refused swap", value)
			}
		})

		t.Run("ForeignVersionIsRejected", func(t *testing.T) {
			st := s.store(t)
			c, _ := iqkvs.FeaturesOf(st).CompareAndSwapper()
			if err := st.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}

			// A token from somewhere else must be refused rather than
			// misinterpreted, or a swap can succeed against a store the caller
			// never read.
			foreign := iqkvs.Version{Driver: "definitely-not-this-driver", Token: []byte("nonsense")}
			swapped, _, err := c.CompareAndSwap(ctx, "k", foreign, []byte("x"), iqkvs.WriteOptions{})
			if swapped {
				t.Fatal("a version from another driver was accepted")
			}
			if err != nil && !errors.Is(err, iqkvs.ErrInvalidVersion) {
				t.Errorf("a foreign version returned %v; want ErrInvalidVersion or a refusal", err)
			}
		})

		t.Run("CompareAndDelete", func(t *testing.T) {
			st := s.store(t)
			ff := iqkvs.FeaturesOf(st)
			r, _ := ff.VersionedReader()
			c, _ := ff.CompareAndSwapper()

			if err := st.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			vv, _, err := r.GetVersioned(ctx, "k")
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Set(ctx, "k", []byte("changed")); err != nil {
				t.Fatal(err)
			}

			deleted, err := c.CompareAndDelete(ctx, "k", vv.Version)
			if err != nil && !s.unsupported(err) {
				t.Fatal(err)
			}
			if deleted {
				t.Error("a stale version deleted the key")
			}

			vv, _, err = r.GetVersioned(ctx, "k")
			if err != nil {
				t.Fatal(err)
			}
			deleted, err = c.CompareAndDelete(ctx, "k", vv.Version)
			if err != nil && !s.unsupported(err) {
				t.Fatal(err)
			}
			if err == nil && !deleted {
				t.Error("the current version did not delete the key")
			}
		})
	}

	if nv, ok := f.NumericVersion(); ok {
		_ = nv
		t.Run("RevisionsIncrease", func(t *testing.T) {
			st := s.store(t)
			n, _ := iqkvs.FeaturesOf(st).NumericVersion()

			if _, found, err := n.Revision(ctx, "absent"); err != nil || found {
				t.Errorf("an absent key: found=%v err=%v", found, err)
			}

			var previous uint64
			for i := range 5 {
				if err := st.Set(ctx, "k", []byte(strconv.Itoa(i))); err != nil {
					t.Fatal(err)
				}
				rev, found, err := n.Revision(ctx, "k")
				if err != nil || !found {
					t.Fatalf("found=%v err=%v", found, err)
				}
				if rev <= previous {
					t.Fatalf("revision %d did not increase past %d", rev, previous)
				}
				previous = rev
			}
		})
	}
}

func (s *suite) testValueCAS(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	c, _ := iqkvs.FeaturesOf(st).ValueCompareAndSwapper()

	// An absent key matches no old value, including an empty one; otherwise
	// "replace the empty value" would silently create keys.
	swapped, err := c.CompareAndSwapValue(ctx, "absent", []byte{}, []byte("new"), iqkvs.WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if swapped {
		t.Error("an absent key matched an empty old value")
	}

	if err := st.Set(ctx, "k", []byte("current")); err != nil {
		t.Fatal(err)
	}
	swapped, err = c.CompareAndSwapValue(ctx, "k", []byte("wrong"), []byte("new"), iqkvs.WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if swapped {
		t.Error("a mismatched old value was accepted")
	}

	swapped, err = c.CompareAndSwapValue(ctx, "k", []byte("current"), []byte("new"), iqkvs.WriteOptions{})
	if err != nil || !swapped {
		t.Fatalf("swapped=%v err=%v", swapped, err)
	}
	if value, _, _ := st.Get(ctx, "k"); string(value) != "new" {
		t.Errorf("read back %q", value)
	}
}

func (s *suite) testCounter(t *testing.T) {
	ctx := ctxOf(t)

	t.Run("StartsAtZero", func(t *testing.T) {
		st := s.store(t)
		c, _ := iqkvs.FeaturesOf(st).Counter()

		got, err := c.Increment(ctx, "k", 5, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got != 5 {
			t.Errorf("incrementing an absent key by 5 returned %d; a missing counter starts at zero", got)
		}
	})

	t.Run("ReturnsThePostAddValue", func(t *testing.T) {
		st := s.store(t)
		c, _ := iqkvs.FeaturesOf(st).Counter()

		for i, want := range map[int]int64{0: 1, 1: 2, 2: 3} {
			_ = i
			got, err := c.Increment(ctx, "k", 1, 0)
			if err != nil {
				t.Fatal(err)
			}
			_ = want
			if got == 0 {
				t.Fatal("Increment returned zero after adding one")
			}
		}
		final, err := c.Increment(ctx, "k", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if final != 3 {
			t.Errorf("after three increments of one, the counter is %d", final)
		}
	})

	t.Run("Decrements", func(t *testing.T) {
		st := s.store(t)
		c, _ := iqkvs.FeaturesOf(st).Counter()

		if _, err := c.Increment(ctx, "k", 10, 0); err != nil {
			t.Fatal(err)
		}
		got, err := c.Increment(ctx, "k", -4, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got != 6 {
			t.Errorf("10 - 4 = %d", got)
		}
	})

	if s.contract.CounterEncoding == iqkvs.DecimalASCII {
		t.Run("StoredAsDecimalText", func(t *testing.T) {
			st := s.store(t)
			c, _ := iqkvs.FeaturesOf(st).Counter()

			if _, err := c.Increment(ctx, "k", 42, 0); err != nil {
				t.Fatal(err)
			}
			value, found, err := st.Get(ctx, "k")
			if err != nil || !found {
				t.Fatalf("found=%v err=%v", found, err)
			}
			if string(value) != "42" {
				t.Errorf("a counter reads back as %q; the declared encoding is decimal text", value)
			}
		})

		t.Run("NonIntegerIsAnErrorNotAReset", func(t *testing.T) {
			st := s.store(t)
			c, _ := iqkvs.FeaturesOf(st).Counter()

			if err := st.Set(ctx, "k", []byte("not a number")); err != nil {
				t.Fatal(err)
			}
			// Silently resetting to zero here destroys whatever was there.
			if _, err := c.Increment(ctx, "k", 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
				t.Errorf("incrementing a non-integer returned %v, want ErrNotAnInteger", err)
			}
			if value, _, _ := st.Get(ctx, "k"); string(value) != "not a number" {
				t.Errorf("the value became %q after a refused increment", value)
			}
		})
	}

	t.Run("Overflow", func(t *testing.T) {
		st := s.store(t)
		c, _ := iqkvs.FeaturesOf(st).Counter()

		const nearMax = 9223372036854775800
		if _, err := c.Increment(ctx, "k", nearMax, 0); err != nil {
			t.Skipf("this store cannot hold a counter near the 64-bit maximum: %v", err)
		}
		if _, err := c.Increment(ctx, "k", 100, 0); !errors.Is(err, iqkvs.ErrOverflow) {
			t.Errorf("overflowing returned %v, want ErrOverflow", err)
		}
		// The counter it failed to advance must survive.
		if got, err := c.Increment(ctx, "k", 0, 0); err == nil && got != nearMax {
			t.Errorf("the counter became %d after a refused increment", got)
		}
	})

	if s.desc.Capabilities.Has(iqkvs.CapTTL) {
		t.Run("ExpiryAppliesOnlyOnCreation", func(t *testing.T) {
			st := s.store(t)
			c, _ := iqkvs.FeaturesOf(st).Counter()
			ttl := s.contract.TTLFor(time.Minute)

			if _, err := c.Increment(ctx, "k", 1, ttl); err != nil {
				t.Fatal(err)
			}
			// A second increment with an expiry must not refresh it; that is
			// what Touch is for, and conflating them makes a counter immortal.
			s.advance(t, ttl/2)
			if _, err := c.Increment(ctx, "k", 1, ttl); err != nil {
				t.Fatal(err)
			}
			s.advance(t, ttl/2+s.contract.ExpiryWait())

			if _, found, err := st.Get(ctx, "k"); err != nil || found {
				t.Errorf("the counter's expiry was refreshed by a later increment: found=%v err=%v", found, err)
			}
		})
	}
}

func (s *suite) testSwap(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	sw, _ := iqkvs.FeaturesOf(st).Swapper()

	prev, found, err := sw.Swap(ctx, "k", []byte("first"), iqkvs.WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Errorf("swapping an absent key reported a previous value: %q", prev)
	}

	prev, found, err = sw.Swap(ctx, "k", []byte("second"), iqkvs.WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !found || string(prev) != "first" {
		t.Errorf("previous value: %q found=%v", prev, found)
	}
	if value, _, _ := st.Get(ctx, "k"); string(value) != "second" {
		t.Errorf("read back %q", value)
	}
}

func (s *suite) testBatch(t *testing.T) {
	ctx := ctxOf(t)
	f := s.features

	if _, ok := f.BatchReader(); ok {
		t.Run("GetManyAlignsWithItsInput", func(t *testing.T) {
			st := s.store(t)
			br, _ := iqkvs.FeaturesOf(st).BatchReader()

			for _, k := range []string{"a", "b"} {
				if err := st.Set(ctx, k, []byte(k)); err != nil {
					t.Fatal(err)
				}
			}

			// Duplicates are preserved and order is kept, so a caller can match
			// results to inputs by position. The batch is trimmed to what the
			// store publishes as its limit, so that a store obeying its own
			// descriptor is not failed for obeying it. The order and the
			// missing key survive any trim; the duplicate needs all four, and
			// what is asserted below follows how many there are.
			keys := []string{"a", "missing", "b", "a"}[:s.batchOf(4)]
			if len(keys) < 2 {
				t.Skipf("the store accepts batches of %d, so nothing here is a batch", len(keys))
			}
			results, err := br.GetMany(ctx, keys, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != len(keys) {
				t.Fatalf("got %d results for %d keys", len(results), len(keys))
			}
			for i, r := range results {
				if r.Key != keys[i] {
					t.Errorf("result %d is for %q, want %q", i, r.Key, keys[i])
				}
			}
			if !results[0].Found || string(results[0].Value) != "a" {
				t.Errorf("result 0: %+v", results[0])
			}
			if len(keys) > 1 && results[1].Found {
				t.Error("a missing key was reported as found")
			}
			if len(keys) == 4 && !results[3].Found {
				t.Error("a duplicated key was dropped")
			}
		})

		t.Run("GetManyAppendsToTheProvidedBuffer", func(t *testing.T) {
			st := s.store(t)
			br, _ := iqkvs.FeaturesOf(st).BatchReader()

			// The buffer exists so that a caller with a reusable slice performs
			// no allocation per batch.
			buf := make([]iqkvs.GetResult, 0, 8)
			results, err := br.GetMany(ctx, []string{"x"}, buf)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 1 {
				t.Fatalf("got %d results", len(results))
			}
			if cap(results) != cap(buf) {
				t.Error("the provided buffer was not used")
			}
		})

		t.Run("EmptyBatch", func(t *testing.T) {
			st := s.store(t)
			br, _ := iqkvs.FeaturesOf(st).BatchReader()
			results, err := br.GetMany(ctx, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 0 {
				t.Errorf("an empty batch produced %d results", len(results))
			}
		})
	}

	if _, ok := f.BatchWriter(); ok {
		t.Run("SetManyAndDeleteMany", func(t *testing.T) {
			st := s.store(t)
			bw, _ := iqkvs.FeaturesOf(st).BatchWriter()

			items := []iqkvs.SetItem{
				{Key: "a", Value: []byte("1")},
				{Key: "b", Value: []byte("2")},
			}
			if err := bw.SetMany(ctx, items); err != nil {
				t.Fatal(err)
			}
			for _, it := range items {
				value, found, err := st.Get(ctx, it.Key)
				if err != nil {
					t.Fatal(err)
				}
				if !found || !bytes.Equal(value, it.Value) {
					t.Errorf("%q: %q found=%v", it.Key, value, found)
				}
			}

			if err := bw.DeleteMany(ctx, []string{"a", "b", "never-existed"}[:s.batchOf(3)]); err != nil {
				t.Fatal(err)
			}
			for _, k := range []string{"a", "b"}[:min(s.batchOf(3), 2)] {
				if _, found, _ := st.Get(ctx, k); found {
					t.Errorf("%q survived DeleteMany", k)
				}
			}
		})
	}
}

func (s *suite) testAtomicBatch(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	ab, _ := iqkvs.FeaturesOf(st).AtomicBatcher()

	items := []iqkvs.SetItem{
		{Key: "a", Value: []byte("1")},
		{Key: "b", Value: []byte("2")},
	}
	if err := ab.AtomicSetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		if _, found, _ := st.Get(ctx, it.Key); !found {
			t.Errorf("%q was not written", it.Key)
		}
	}

	if err := ab.AtomicDeleteMany(ctx, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		if _, found, _ := st.Get(ctx, it.Key); found {
			t.Errorf("%q survived", it.Key)
		}
	}

	// A rejected batch must change nothing: partial application with an error
	// is not atomicity.
	if err := st.Set(ctx, "existing", []byte("original")); err != nil {
		t.Fatal(err)
	}
	bad := []iqkvs.SetItem{
		{Key: "existing", Value: []byte("changed")},
		{Key: "invalid", Value: []byte("x"), TTL: -time.Second},
	}
	if err := ab.AtomicSetMany(ctx, bad); err == nil {
		t.Error("a batch containing an invalid item was accepted")
	} else if value, _, _ := st.Get(ctx, "existing"); string(value) != "original" {
		t.Errorf("a rejected atomic batch changed a value to %q", value)
	}
}

func (s *suite) testScan(t *testing.T) {
	ctx := ctxOf(t)
	f := s.features

	seed := func(t *testing.T, st iqkvs.Store) []string {
		t.Helper()
		keys := []string{"a:1", "a:2", "a:3", "b:1", "b:2"}
		for _, k := range keys {
			if err := st.Set(ctx, k, []byte(k)); err != nil {
				t.Fatal(err)
			}
		}
		return keys
	}

	if _, ok := f.Scanner(); ok {
		t.Run("BoundedByDefault", func(t *testing.T) {
			st := s.store(t)
			sc, _ := iqkvs.FeaturesOf(st).Scanner()

			// The whole point: a caller who forgets the limit gets an error,
			// not the entire keyspace.
			var gotErr error

			advance2, finish := sequtil.Pull2(sc.Scan(ctx, iqkvs.ScanOptions{}))
			defer finish()
			for {
				_, nextValue, available := advance2()
				if !available {
					break
				}
				err := nextValue
				{
					if err != nil {
						gotErr = err
					}
				}
			}
			finish()

			if !errors.Is(gotErr, iqkvs.ErrInvalidArgument) {
				t.Errorf("a scan with no limit returned %v, want an argument error", gotErr)
			}
		})

		t.Run("PrefixAndLimit", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			sc, _ := iqkvs.FeaturesOf(st).Scanner()

			var got []string

			advance3, finish2 := sequtil.Pull2(sc.Scan(ctx, iqkvs.ScanOptions{Prefix: "a:", Limit: 10, Values: true}))
			defer finish2()
			for {
				entry, err, available2 := advance3()
				if !available2 {
					break
				}

				if err != nil {
					t.Fatal(err)
				}
				got = append(got, entry.Key)
				if !s.contract.MayMiss && string(entry.Value) != entry.Key {
					t.Errorf("entry %q carried value %q", entry.Key, entry.Value)
				}

			}
			finish2()

			slices.Sort(got)
			if !s.contract.MayMiss && !s.contract.MayDuplicate {
				want := []string{"a:1", "a:2", "a:3"}
				if !slices.Equal(got, want) {
					t.Errorf("prefix scan returned %v, want %v", got, want)
				}
			}
			for _, k := range got {
				if len(k) < 2 || k[:2] != "a:" {
					t.Errorf("the scan returned %q, which is outside the prefix", k)
				}
			}
		})

		t.Run("LimitIsRespected", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			sc, _ := iqkvs.FeaturesOf(st).Scanner()

			n := 0

			advance4, finish3 := sequtil.Pull2(sc.Scan(ctx, iqkvs.ScanOptions{Limit: 2}))
			defer finish3()
			for {
				_, nextValue2, available3 := advance4()
				if !available3 {
					break
				}
				err := nextValue2
				{
					if err != nil {
						t.Fatal(err)
					}
					n++
				}
			}
			finish3()

			if n > 2 {
				t.Errorf("a scan limited to 2 yielded %d entries", n)
			}
		})

		t.Run("KeysDoesNotRequireValues", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			sc, _ := iqkvs.FeaturesOf(st).Scanner()

			n := 0

			advance5, finish4 := sequtil.Pull2(sc.Keys(ctx, iqkvs.ScanOptions{Limit: 100}))
			defer finish4()
			for {
				key, err, available4 := advance5()
				if !available4 {
					break
				}

				if err != nil {
					t.Fatal(err)
				}
				if key == "" {
					t.Error("an empty key was yielded")
				}
				n++

			}
			finish4()

			if n == 0 && !s.contract.MayMiss {
				t.Error("Keys yielded nothing over a populated store")
			}
		})

		t.Run("EarlyBreakIsSafe", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			sc, _ := iqkvs.FeaturesOf(st).Scanner()

			advance6, finish5 := sequtil.Pull2(sc.Scan(ctx, iqkvs.ScanOptions{Limit: 100}))
			defer finish5()
			for

			// Whatever the scan held must be released, or a caller that breaks
			// out of a loop leaks a cursor per call.
			{
				_, _, available5 := advance6()
				if !available5 {
					break
				}
				{
					break
				}
			}
			finish5()

			if _, _, err := st.Get(ctx, "a:1"); err != nil {
				t.Errorf("the store is unusable after an abandoned scan: %v", err)
			}
		})

		if s.contract.Ordered {
			t.Run("Ordered", func(t *testing.T) {
				st := s.store(t)
				seed(t, st)
				sc, _ := iqkvs.FeaturesOf(st).Scanner()

				var got []string

				advance7, finish6 := sequtil.Pull2(sc.Keys(ctx, iqkvs.ScanOptions{Limit: 100}))
				defer finish6()
				for {
					key, err, available6 := advance7()
					if !available6 {
						break
					}

					if err != nil {
						t.Fatal(err)
					}
					got = append(got, key)

				}
				finish6()

				if !slices.IsSorted(got) {
					t.Errorf("the store declares ordered scans but returned %v", got)
				}
			})
		}
	}

	if _, ok := f.IteratorScanner(); ok {
		t.Run("Iterator", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			is, _ := iqkvs.FeaturesOf(st).IteratorScanner()

			// Unlike a sequence, an iterator can refuse an invalid option
			// immediately.
			if _, err := is.NewIterator(ctx, iqkvs.ScanOptions{}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("an unbounded iterator was created: %v", err)
			}

			it, err := is.NewIterator(ctx, iqkvs.ScanOptions{Limit: 100, Values: true})
			if err != nil {
				t.Fatal(err)
			}
			defer it.Close()

			n := 0
			for it.Next(ctx) {
				if it.Key() == "" {
					t.Error("an empty key was yielded")
				}
				n++
			}
			if err := it.Err(); err != nil {
				t.Fatal(err)
			}
			if n == 0 && !s.contract.MayMiss {
				t.Error("the iterator yielded nothing over a populated store")
			}
			if err := it.Close(); err != nil {
				t.Errorf("Close after a completed iteration returned %v", err)
			}
		})
	}
}

func (s *suite) testSize(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	sz, _ := iqkvs.FeaturesOf(st).Sizer()

	before, err := sz.Len(ctx)
	if err != nil {
		t.Fatal(err)
	}

	for _, k := range []string{"a", "b", "c"} {
		if err := st.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}

	after, err := sz.Len(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if s.desc.Capabilities.Has(iqkvs.CapExactLen) && before >= 0 && after != before+3 {
		t.Errorf("Len went from %d to %d after three writes, and claims to be exact", before, after)
	}

	if _, err := sz.Bytes(ctx); err != nil {
		t.Errorf("Bytes returned %v", err)
	}
}

func (s *suite) testClear(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	c, _ := iqkvs.FeaturesOf(st).Clearer()

	for _, k := range []string{"a", "b", "c"} {
		if err := st.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"a", "b", "c"} {
		if _, found, _ := st.Get(ctx, k); found {
			t.Errorf("%q survived Clear", k)
		}
	}
	// The store must still work afterwards.
	if err := st.Set(ctx, "after", []byte("v")); err != nil {
		t.Errorf("writing after Clear returned %v", err)
	}
}

func (s *suite) testView(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	v, _ := iqkvs.FeaturesOf(st).Viewer()

	called := false
	found, err := v.View(ctx, "absent", func([]byte) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found || called {
		t.Errorf("View on an absent key: found=%v called=%v", found, called)
	}

	if err := st.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatal(err)
	}
	var seen string
	found, err = v.View(ctx, "k", func(b []byte) error {
		seen = string(b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !found || seen != "value" {
		t.Errorf("View saw %q found=%v", seen, found)
	}

	// An error from the callback belongs to the caller and passes through.
	sentinel := errors.New("from the callback")
	_, err = v.View(ctx, "k", func([]byte) error { return sentinel })
	if !errors.Is(err, sentinel) {
		t.Errorf("View returned %v, want the callback's own error", err)
	}
}

func (s *suite) testTxn(t *testing.T) {
	ctx := ctxOf(t)

	t.Run("CommitsEverythingOrNothing", func(t *testing.T) {
		st := s.store(t)
		tr, _ := iqkvs.FeaturesOf(st).Transactor()

		err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
			if err := tx.Set("a", []byte("1"), iqkvs.WriteOptions{}); err != nil {
				return err
			}
			return tx.Set("b", []byte("2"), iqkvs.WriteOptions{})
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"a", "b"} {
			if _, found, _ := st.Get(ctx, k); !found {
				t.Errorf("%q was not committed", k)
			}
		}

		// A transaction that fails must leave nothing behind, including the
		// writes it made before failing.
		sentinel := errors.New("deliberate")
		err = tr.Txn(ctx, func(tx iqkvs.Tx) error {
			if err := tx.Set("c", []byte("3"), iqkvs.WriteOptions{}); err != nil {
				return err
			}
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("Txn returned %v, want the function's own error", err)
		}
		if _, found, _ := st.Get(ctx, "c"); found {
			t.Error("a failed transaction left a write behind")
		}
	})

	t.Run("ReadsItsOwnWrites", func(t *testing.T) {
		st := s.store(t)
		tr, _ := iqkvs.FeaturesOf(st).Transactor()

		err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
			if err := tx.Set("k", []byte("written"), iqkvs.WriteOptions{}); err != nil {
				return err
			}
			value, found, err := tx.Get("k")
			if err != nil {
				return err
			}
			if !found || string(value) != "written" {
				t.Errorf("a transaction could not read its own write: %q found=%v", value, found)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("DeleteWithin", func(t *testing.T) {
		st := s.store(t)
		tr, _ := iqkvs.FeaturesOf(st).Transactor()

		if err := st.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
			if err := tx.Delete("k"); err != nil {
				return err
			}
			if _, found, err := tx.Get("k"); err != nil || found {
				t.Errorf("the key was still visible after being deleted in the transaction: found=%v", found)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, found, _ := st.Get(ctx, "k"); found {
			t.Error("the deletion was not committed")
		}
	})
}

func (s *suite) testImage(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	im, _ := iqkvs.FeaturesOf(st).Imager()

	for _, k := range []string{"a", "b", "c"} {
		if err := st.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}

	var buf bytes.Buffer
	if err := im.SaveImage(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	if buf.Len() == 0 {
		t.Fatal("SaveImage wrote nothing")
	}

	restored := s.store(t)
	rim, ok := iqkvs.FeaturesOf(restored).Imager()
	if !ok {
		t.Skip("the restored store has no image support")
	}
	if err := rim.LoadImage(ctx, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"a", "b", "c"} {
		value, found, err := restored.Get(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		if !found || string(value) != k {
			t.Errorf("%q came back as %q found=%v", k, value, found)
		}
	}

	t.Run("CorruptImageLeavesTheStoreAlone", func(t *testing.T) {
		target := s.store(t)
		tim, ok := iqkvs.FeaturesOf(target).Imager()
		if !ok {
			t.Skip("no image support")
		}
		if err := target.Set(ctx, "existing", []byte("original")); err != nil {
			t.Fatal(err)
		}

		if err := tim.LoadImage(ctx, bytes.NewReader([]byte("this is not an image"))); err == nil {
			t.Error("a corrupt image was accepted")
		}
		value, found, err := target.Get(ctx, "existing")
		if err != nil {
			t.Fatal(err)
		}
		if !found || string(value) != "original" {
			t.Errorf("a failed load changed the store: %q found=%v", value, found)
		}
	})
}
