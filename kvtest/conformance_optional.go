package kvtest

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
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

// checkDefaultExpiry holds a store that gives plain writes an expiry to the one
// it declared, and then removes that expiry so that the caller can go on to ask
// about a persistent key. It reports whether it could.
//
// The plain write is checked rather than excused: it must be scheduled, and
// for about as long as declared, because a store that gave it some other expiry
// would pass a check that asked only whether one was there. The bound is loose
// below, since a store whose clock the suite cannot hold still has time pass
// between the write and the question.
//
// A persistent key is then made with Persist, which is how a caller of such a
// store makes one on purpose. A store with no Persist cannot hold a persistent
// key at all, and the case logs that the state went unasked rather than
// pretending it was answered.
func (s *suite) checkDefaultExpiry(t *testing.T, st iqkvs.Store, r iqkvs.ExpirationReader, key string) bool {
	t.Helper()
	ctx := ctxOf(t)
	d := s.opts.DefaultExpiry

	info, err := r.Expiration(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	// The lower bound is the declared default less the store's own resolution
	// where the suite controls the clock, because then no time passes that the
	// case did not arrange, and half the default where it does not: a store
	// with a coarse clock and a real one running underneath cannot be held to
	// the nanosecond. A store declaring an hour and giving thirteen minutes
	// used to pass either way.
	lower := d / 2
	if s.opts.Clock != nil {
		lower = d - s.desc.TTL.Resolution - time.Millisecond
	}
	switch {
	case info.State != iqkvs.ExpirationScheduled:
		t.Errorf("a plain write to a store declaring a default expiry of %v reported %v", d, info.State)
	case info.Remaining < lower || info.Remaining > d+s.contract.ExpiryWait():
		t.Errorf("a plain write to a store declaring a default expiry of %v is due to expire in %v", d, info.Remaining)
	}

	p, ok := iqkvs.FeaturesOf(st).Persister()
	if !ok {
		t.Log("the store gives plain writes an expiry and has no Persist, so the persistent state was not asked about")
		return false
	}
	if found, err := p.Persist(ctx, key); err != nil || !found {
		t.Fatalf("Persist: found=%v err=%v", found, err)
	}
	return true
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
	// "replace the empty value" would silently create keys. Both spellings of
	// an empty value are tried, because a driver that reads one of them as a
	// request for the key to be absent passes when only the other is used: the
	// file driver read a nil old that way, so the sequence every caller writes,
	// reading a value and swapping against what came back, created the key
	// whenever the read found nothing.
	for _, old := range map[string][]byte{"empty": {}, "nil": nil} {
		swapped, err := c.CompareAndSwapValue(ctx, "absent", old, []byte("new"), iqkvs.WriteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if swapped {
			t.Error("an absent key matched an old value of no bytes")
		}
		if _, found, err := st.Get(ctx, "absent"); err != nil || found {
			t.Errorf("the refused swap created the key: found=%v err=%v", found, err)
		}
	}

	// A key that holds no bytes is a key that holds a value, and a swap against
	// an old value of no bytes must take effect on it. The file driver refused
	// this one, for the same reason it created the key above.
	if err := st.Set(ctx, "empty", nil); err != nil {
		t.Fatal(err)
	}
	for _, old := range []([]byte){{}, nil} {
		swapped, err := c.CompareAndSwapValue(ctx, "empty", old, []byte("filled"), iqkvs.WriteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !swapped {
			t.Fatal("a stored value of no bytes did not match an old value of no bytes")
		}
		// Put it back for the second spelling.
		if err := st.Set(ctx, "empty", nil); err != nil {
			t.Fatal(err)
		}
	}

	if err := st.Set(ctx, "k", []byte("current")); err != nil {
		t.Fatal(err)
	}
	swapped, err := c.CompareAndSwapValue(ctx, "k", []byte("wrong"), []byte("new"), iqkvs.WriteOptions{})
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
			// It starts with a result of the caller's, because a store that
			// overwrites the slice answers as one that appends when it is empty.
			buf := make([]iqkvs.GetResult, 1, 8)
			buf[0] = iqkvs.GetResult{Key: "held", Value: []byte("kept"), Found: true}
			results, err := br.GetMany(ctx, []string{"x"}, buf)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 2 || results[0].Key != "held" || string(results[0].Value) != "kept" || results[1].Key != "x" {
				t.Fatalf("got %d results, want the one the buffer held and then the one asked for", len(results))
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
	switch err := ab.AtomicSetMany(ctx, bad); {
	case err != nil:
		if value, _, _ := st.Get(ctx, "existing"); string(value) != "original" {
			t.Errorf("a rejected atomic batch changed a value to %q", value)
		}
	default:
		t.Error("a batch containing an invalid item was accepted")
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
			for _, err := range sc.Scan(ctx, iqkvs.ScanOptions{}) {
				if err != nil {
					gotErr = err
				}
			}
			if !errors.Is(gotErr, iqkvs.ErrInvalidArgument) {
				t.Errorf("a scan with no limit returned %v, want an argument error", gotErr)
			}
		})

		t.Run("PrefixAndLimit", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			sc, _ := iqkvs.FeaturesOf(st).Scanner()

			var got []string
			for entry, err := range sc.Scan(ctx, iqkvs.ScanOptions{Prefix: "a:", Limit: 10, Values: true}) {
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, entry.Key)
				if !s.contract.MayMiss && string(entry.Value) != entry.Key {
					t.Errorf("entry %q carried value %q", entry.Key, entry.Value)
				}
			}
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
			for _, err := range sc.Scan(ctx, iqkvs.ScanOptions{Limit: 2}) {
				if err != nil {
					t.Fatal(err)
				}
				n++
			}
			if n > 2 {
				t.Errorf("a scan limited to 2 yielded %d entries", n)
			}
		})

		t.Run("KeysDoesNotRequireValues", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			sc, _ := iqkvs.FeaturesOf(st).Scanner()

			n := 0
			for key, err := range sc.Keys(ctx, iqkvs.ScanOptions{Limit: 100}) {
				if err != nil {
					t.Fatal(err)
				}
				if key == "" {
					t.Error("an empty key was yielded")
				}
				n++
			}
			if n == 0 && !s.contract.MayMiss {
				t.Error("Keys yielded nothing over a populated store")
			}
		})

		t.Run("EarlyBreakIsSafe", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			sc, _ := iqkvs.FeaturesOf(st).Scanner()

			for range sc.Scan(ctx, iqkvs.ScanOptions{Limit: 100}) {
				break
			}
			// Whatever the scan held must be released, or a caller that breaks
			// out of a loop leaks a cursor per call.
			if _, _, err := st.Get(ctx, "a:1"); err != nil {
				t.Errorf("the store is unusable after an abandoned scan: %v", err)
			}
		})

		t.Run("RangeBounds", func(t *testing.T) {
			st := s.store(t)
			seed(t, st)
			o := iqkvs.ScanOptions{Start: "a:2", End: "b:2", Limit: 100}

			// A limit smaller than the range takes the range's first keys,
			// counted from Start. The query o never reaches its limit, so a
			// store that counted the limit from the start of the keyspace and
			// applied the bounds afterwards answers it correctly, and answers
			// this one with a:2 alone.
			lo := iqkvs.ScanOptions{Start: "a:2", End: "b:2", Limit: 2}

			for _, e := range enumerate(ctx, st, o) {
				if !s.contract.Ordered {
					// A range over keys that come back in no order has no
					// first key, and with a limit it would be an arbitrary
					// part of the range, so a store without ordered scans
					// refuses one, as ScanOptions says a range requires an
					// ordered store.
					if !errors.Is(e.err, iqkvs.ErrUnsupported) {
						t.Errorf("a store without ordered scans answered a range through %s with %d keys and %v, "+
							"want it refused as unsupported", e.via, len(e.keys), e.err)
					}
					continue
				}
				if e.err != nil {
					t.Errorf("a range over an ordered store failed through %s: %v", e.via, e.err)
					continue
				}
				// Counts and positions, not keys: a failure message carries no
				// key, the suite's own fixtures included.
				if n := outside(e.keys, o); n > 0 {
					t.Errorf("the range through %s yielded %d keys, %d of them outside it", e.via, len(e.keys), n)
				}
				if want := []string{"a:2", "a:3", "b:1"}; !s.contract.MayMiss && !slices.Equal(e.keys, want) {
					t.Errorf("the range through %s yielded %d keys, want the range's %d in order; "+
						"they differ from position %d", e.via, len(e.keys), len(want), divergence(e.keys, want))
				}
				if len(e.wrong) > 0 && !s.contract.MayMiss {
					t.Errorf("the range through %s carried a value other than the one written for %d keys",
						e.via, len(e.wrong))
				}
			}
			if !s.contract.Ordered {
				return
			}

			for _, e := range enumerate(ctx, st, lo) {
				if e.err != nil {
					t.Errorf("a limited range over an ordered store failed through %s: %v", e.via, e.err)
					continue
				}
				if len(e.keys) > lo.Limit {
					t.Errorf("a range limited to %d through %s yielded %d keys", lo.Limit, e.via, len(e.keys))
				}
				if n := outside(e.keys, lo); n > 0 {
					t.Errorf("the limited range through %s yielded %d keys, %d of them outside it",
						e.via, len(e.keys), n)
				}
				if want := []string{"a:2", "a:3"}; !s.contract.MayMiss && !s.contract.MayDuplicate &&
					!slices.Equal(e.keys, want) {
					t.Errorf("the first %d keys of the range through %s were not the range's first %d in order: "+
						"%d yielded, differing from position %d",
						lo.Limit, e.via, len(want), len(e.keys), divergence(e.keys, want))
				}
				if len(e.wrong) > 0 && !s.contract.MayMiss {
					t.Errorf("the limited range through %s carried a value other than the one written for %d keys",
						e.via, len(e.wrong))
				}
			}
		})

		if !s.contract.Ordered {
			t.Run("ReverseNeedsAnOrder", func(t *testing.T) {
				st := s.store(t)
				seed(t, st)

				// Reversing no order yields some order, which a caller would
				// read as the reverse of the one it never had.
				for _, e := range enumerate(ctx, st, iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 100}) {
					if !errors.Is(e.err, iqkvs.ErrUnsupported) {
						t.Errorf("a store without ordered scans answered a reverse scan through %s with %v, "+
							"want it refused", e.via, e.err)
					}
				}
			})
		}

		if s.contract.Ordered {
			t.Run("Ordered", func(t *testing.T) {
				st := s.store(t)
				seed(t, st)
				sc, _ := iqkvs.FeaturesOf(st).Scanner()

				var got []string
				for key, err := range sc.Keys(ctx, iqkvs.ScanOptions{Limit: 100}) {
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, key)
				}
				if !slices.IsSorted(got) {
					t.Errorf("the store declares ordered scans but returned %v", got)
				}
			})
		}

		if walks := s.unofferedWalks(); len(walks) > 0 {
			t.Run("RefusesAWalkItDoesNotOffer", func(t *testing.T) {
				st := s.store(t)
				seed(t, st)
				for _, w := range walks {
					s.refusesAWalk(t, st, w)
				}
			})

			t.Run("SaysItIsClosedBeforeItRefusesAWalk", func(t *testing.T) {
				st := s.store(t)
				m, ok := st.(iqkvs.ManagedStore)
				if !ok {
					t.Skip("not a managed store")
				}
				if err := m.Close(); err != nil {
					t.Fatal(err)
				}
				for _, w := range walks {
					saysItIsClosed(t, st, w)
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

// unoffered is a walk a store's descriptor says it does not offer, which it
// must therefore refuse.
type unoffered struct {
	name string            // what the walk is, for a failure message
	o    iqkvs.ScanOptions // the walk
	// sequences says whether refusesAWalk asks Keys and Scan as well as
	// NewIterator; saysItIsClosed asks all three whatever it says. A range
	// and a reverse walk are asked of all three by RangeBounds and
	// ReverseNeedsAnOrder, which accept a refusal from an iterator's Err, so
	// for those two refusesAWalk asks only NewIterator, and holds it to
	// refusing when it is created.
	sequences bool
}

// unofferedWalks returns the walks the store's descriptor does not offer.
//
// A range and a reverse walk need an ordered scan, as [iqkvs.ScanOptions]
// says of Start and End, and a reverse walk of no order would be read as the
// reverse of an order the store never had. A consistent walk needs
// [iqkvs.CapConsistentScan], which [iqkvs.ScanOptions.Consistent] says in as
// many words; the driver report's sixth item holds that capability and
// [iqkvs.ScanDescriptor.Snapshot] to agree. A cursor needs
// [iqkvs.ScanDescriptor.Resumable]: a store that cannot resume and takes one
// anyway begins again, or somewhere else, and a caller resuming cannot tell
// that answer from the one it asked for.
func (s *suite) unofferedWalks() []unoffered {
	var out []unoffered
	if !s.contract.Ordered {
		out = append(out,
			unoffered{name: "a range", o: iqkvs.ScanOptions{Start: "a:2", End: "b:2", Limit: 100}},
			unoffered{name: "a reverse walk", o: iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 100}},
		)
	}
	if !s.desc.Capabilities.Has(iqkvs.CapConsistentScan) {
		out = append(out, unoffered{
			name: "a consistent walk", o: iqkvs.ScanOptions{Consistent: true, Limit: 100}, sequences: true,
		})
	}
	if !s.contract.ScanResumable {
		// Any token will do: a store without a resumable enumeration has
		// none it could have issued, so it has no reason to read this one.
		out = append(out, unoffered{
			name: "a resumed walk", o: iqkvs.ScanOptions{Cursor: "a:1", Limit: 100}, sequences: true,
		})
	}
	return out
}

// refusesAWalk requires st to refuse w as unsupported: through Keys and Scan
// where w says so, and through NewIterator, where the store has one, from
// NewIterator itself.
//
// An iterator can refuse when it is created, which is what
// [iqkvs.IteratorScanner] offers over a sequence, and a caller who tests the
// error NewIterator returned for [iqkvs.ErrUnsupported] to fall back to a walk
// the store does offer takes an iterator that refuses only from Err for an
// empty answer.
func (s *suite) refusesAWalk(t *testing.T, st iqkvs.Store, w unoffered) {
	t.Helper()
	ctx := ctxOf(t)
	if w.sequences {
		for _, e := range enumerate(ctx, st, w.o) {
			if e.via == "NewIterator" {
				continue
			}
			if !errors.Is(e.err, iqkvs.ErrUnsupported) {
				t.Errorf("a store whose descriptor does not offer %s answered one through %s with %d keys and %v, "+
					"want it refused as unsupported", w.name, e.via, len(e.keys), e.err)
			}
		}
	}

	is, ok := iqkvs.FeaturesOf(st).IteratorScanner()
	if !ok {
		return
	}
	withValues := w.o
	withValues.Values = true
	it, err := is.NewIterator(ctx, withValues)
	if err == nil {
		n := 0
		for it.Next(ctx) {
			n++
		}
		t.Errorf("NewIterator created an iterator for %s, which the descriptor does not offer, "+
			"and the iterator yielded %d entries and %v; want NewIterator itself to refuse it as unsupported",
			w.name, n, errors.Join(it.Err(), it.Close()))
		return
	}
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("NewIterator refused %s, which the descriptor does not offer, with %v, "+
			"want it refused as unsupported", w.name, err)
	}
}

// saysItIsClosed requires a closed st to answer w, a walk its descriptor does
// not offer, with an error wrapping [iqkvs.ErrClosed], through Keys, Scan and,
// where it has one, NewIterator, which may report it from NewIterator itself
// or from the iterator's Err.
//
// [iqkvs.ManagedStore] says that operations after Close report ErrClosed. A
// store that judges the walk before it asks whether it is closed says
// unsupported instead, which tells its caller to change the request when what
// has to change is when it is made.
func saysItIsClosed(t *testing.T, st iqkvs.Store, w unoffered) {
	t.Helper()
	for _, e := range enumerate(ctxOf(t), st, w.o) {
		if !errors.Is(e.err, iqkvs.ErrClosed) {
			t.Errorf("a closed store asked for %s, which its descriptor does not offer, answered through %s "+
				"with %d keys and %v, want ErrClosed", w.name, e.via, len(e.keys), e.err)
		}
	}
}

// outside counts the keys that fall outside o's range [Start, End).
func outside(keys []string, o iqkvs.ScanOptions) int {
	n := 0
	for _, k := range keys {
		if k < o.Start || (o.End != "" && k >= o.End) {
			n++
		}
	}
	return n
}

// divergence is the position of the first key at which got and want differ,
// or the length of the shorter where one begins the other, so that a failure
// can say where an answer went wrong without printing a key.
func divergence(got, want []string) int {
	for i, k := range got {
		if i >= len(want) || k != want[i] {
			return i
		}
	}
	return len(got)
}

// enumerated is what one way into an enumeration gave.
type enumerated struct {
	via   string   // Keys, Scan or NewIterator
	keys  []string // the keys it yielded, in the order it yielded them
	wrong []string // the keys it yielded with a value other than the key itself
	err   error    // the error that ended it, or nil
}

// enumerate asks st for o through each way into an enumeration it offers:
// Keys, Scan and, where it has one, NewIterator. A store can implement each of
// them separately, so an answer through Keys says nothing about the others.
//
// Scan and NewIterator are asked for values, and a value is wrong unless it
// is its own key, which is what the scan cases' seed writes under every key.
func enumerate(ctx context.Context, st iqkvs.Store, o iqkvs.ScanOptions) []enumerated {
	f := iqkvs.FeaturesOf(st)
	sc, _ := f.Scanner()
	withValues := o
	withValues.Values = true

	keys := enumerated{via: "Keys"}
	for key, err := range sc.Keys(ctx, o) {
		if err != nil {
			keys.err = err
			break
		}
		keys.keys = append(keys.keys, key)
	}

	scan := enumerated{via: "Scan"}
	for entry, err := range sc.Scan(ctx, withValues) {
		if err != nil {
			scan.err = err
			break
		}
		scan.keys = append(scan.keys, entry.Key)
		if string(entry.Value) != entry.Key {
			scan.wrong = append(scan.wrong, entry.Key)
		}
	}

	out := []enumerated{keys, scan}
	is, ok := f.IteratorScanner()
	if !ok {
		return out
	}
	iterated := enumerated{via: "NewIterator"}
	it, err := is.NewIterator(ctx, withValues)
	if err != nil {
		iterated.err = err
		return append(out, iterated)
	}
	for it.Next(ctx) {
		iterated.keys = append(iterated.keys, it.Key())
		if string(it.Value()) != it.Key() {
			iterated.wrong = append(iterated.wrong, it.Key())
		}
	}
	iterated.err = errors.Join(it.Err(), it.Close())
	return append(out, iterated)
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

// A prefix operation is the one capability a wrapper can get wrong in a way that
// costs somebody else's data: a namespaced store whose DeletePrefix escapes its
// own prefix deletes another tenant's keys. Until this case existed, nothing ran
// either prefix method at all, so the wrapper gate's claim that each row is held
// to the suite meant, for these two capabilities and for flush, only that the
// method was present.
func (s *suite) testPrefixDelete(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	pd, _ := iqkvs.FeaturesOf(st).PrefixDeleter()

	// "pp" is the trap: it begins with "p" but not with "p/", and a store
	// comparing the prefix as a string rather than as a boundary deletes it.
	written := map[string]string{"p/a": "1", "p/b": "2", "q/a": "3", "pp": "4"}
	for k, v := range written {
		if err := st.Set(ctx, k, []byte(v)); err != nil {
			t.Fatal(err)
		}
	}

	if err := pd.DeletePrefix(ctx, "p/"); err != nil {
		t.Fatal(err)
	}
	for k := range written {
		_, found, err := st.Get(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		if want := !strings.HasPrefix(k, "p/"); found != want {
			t.Errorf("after deleting the prefix %q, %q present = %v, want %v", "p/", k, found, want)
		}
	}

	// A prefix nothing matches removes nothing and is not an error: a caller
	// tidying up after work that wrote nothing would otherwise have to know
	// whether it had.
	if err := pd.DeletePrefix(ctx, "nothing-has-this/"); err != nil {
		t.Errorf("deleting a prefix no key has: %v", err)
	}
	if _, found, _ := st.Get(ctx, "q/a"); !found {
		t.Error("a key outside the prefix was removed by a delete that matched nothing")
	}
}

func (s *suite) testPrefixLen(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	pc, _ := iqkvs.FeaturesOf(st).PrefixCounter()

	for _, k := range []string{"p/a", "p/b", "q/a", "pp"} {
		if err := st.Set(ctx, k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	n, err := pc.LenPrefix(ctx, "p/")
	if err != nil {
		t.Fatal(err)
	}
	// A store that does not claim exact counts may answer -1, which
	// [iqkvs.PrefixCounter] documents as the answer when the count is
	// unknown, as the Size case accepts [iqkvs.Sizer]'s -1 from Len.
	switch exact := s.desc.Capabilities.Has(iqkvs.CapExactLen); {
	case exact && n != 2:
		t.Errorf("LenPrefix(%q) = %d, and two keys have it", "p/", n)
	default:
		if !exact && n < -1 {
			t.Errorf("LenPrefix(%q) = %d, which is neither a count nor the -1 that says the count is unknown", "p/", n)
		}
	}

	switch n, err := pc.LenPrefix(ctx, "nothing-has-this/"); {
	case err != nil:
		t.Errorf("counting a prefix no key has: %v", err)
	default:
		if s.desc.Capabilities.Has(iqkvs.CapExactLen) && n != 0 {
			t.Errorf("LenPrefix of a prefix no key has = %d", n)
		}
	}

	if pd, ok := iqkvs.FeaturesOf(st).PrefixDeleter(); ok {
		if err := pd.DeletePrefix(ctx, "p/"); err != nil {
			t.Fatal(err)
		}
		switch n, err := pc.LenPrefix(ctx, "p/"); {
		case err != nil:
			t.Fatal(err)
		default:
			if s.desc.Capabilities.Has(iqkvs.CapExactLen) && n != 0 {
				t.Errorf("after deleting the prefix, LenPrefix = %d", n)
			}
		}
	}
}

// Flush is about durability rather than about content, so what it is held to is
// that it answers, that it does not lose what was written before it, and that
// the store still works after it.
func (s *suite) testFlush(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	f, _ := iqkvs.FeaturesOf(st).Flusher()

	for _, k := range []string{"a", "b"} {
		if err := st.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"a", "b"} {
		value, found, err := st.Get(ctx, k)
		if err != nil || !found || string(value) != k {
			t.Errorf("%q after Flush: value=%q found=%v err=%v", k, value, found, err)
		}
	}
	if err := st.Set(ctx, "after", []byte("v")); err != nil {
		t.Errorf("writing after Flush returned %v", err)
	}
	// Twice, because a flush that closed something the second call needs would
	// be a store that works once.
	if err := f.Flush(ctx); err != nil {
		t.Errorf("a second Flush returned %v", err)
	}
}

// A time to live computed from a deadline that has already passed is negative,
// which is how a caller writes one by accident: a cache refreshing an entry
// "for as long as the token has left" does it whenever the token has expired.
// The portable rule is that such a write is refused, and what makes the rule
// worth checking everywhere is the alternative: a store reading anything that
// is not positive as "no expiry" stores the entry for ever, which is the
// opposite of what the caller asked and is invisible until the key is still
// there weeks later. The reference model did that on Swap and on both
// compare-and-swaps until this case existed.
func (s *suite) testNegativeExpiry(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	f := iqkvs.FeaturesOf(st)
	const past = -time.Minute

	refused := func(t *testing.T, name string, err error) {
		t.Helper()
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("%s with a negative expiry: %v", name, err)
		}
		if _, found, _ := st.Get(ctx, "negative"); found {
			t.Errorf("%s with a negative expiry wrote the key anyway", name)
			_ = st.Delete(ctx, "negative")
		}
	}

	if w, ok := f.TTLWriter(); ok {
		refused(t, "SetTTL", w.SetTTL(ctx, "negative", []byte("v"), past))
	}
	if c, ok := f.ConditionalWriter(); ok {
		_, err := c.Create(ctx, "negative", []byte("v"), iqkvs.WriteOptions{TTL: past})
		refused(t, "Create", err)
	}
	if sw, ok := f.Swapper(); ok {
		_, _, err := sw.Swap(ctx, "negative", []byte("v"), iqkvs.WriteOptions{TTL: past})
		refused(t, "Swap", err)
	}
	if cas, ok := f.CompareAndSwapper(); ok {
		_, _, err := cas.CompareAndSwap(ctx, "negative", iqkvs.Version{}, []byte("v"),
			iqkvs.WriteOptions{TTL: past})
		refused(t, "CompareAndSwap", err)
	}
	if bw, ok := f.BatchWriter(); ok {
		refused(t, "SetMany", bw.SetMany(ctx, []iqkvs.SetItem{
			{Key: "negative", Value: []byte("v"), TTL: past},
		}))
	}
	if c, ok := f.Counter(); ok {
		_, err := c.Increment(ctx, "negative-counter", 1, past)
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("Increment with a negative expiry: %v", err)
		}
	}

	// The ones that need the key to be there first. A store that keeps nothing,
	// which the discarding store is and which the suite runs, has no such key
	// to make, so what follows is asked of it and its value is not.
	if err := st.Set(ctx, "present", []byte("v")); err != nil {
		t.Fatal(err)
	}
	_, kept, err := st.Get(ctx, "present")
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := f.ConditionalWriter(); ok {
		_, err := c.Replace(ctx, "present", []byte("w"), iqkvs.WriteOptions{TTL: past})
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("Replace with a negative expiry: %v", err)
		}
	}
	if cas, ok := f.ValueCompareAndSwapper(); ok {
		_, err := cas.CompareAndSwapValue(ctx, "present", []byte("v"), []byte("w"),
			iqkvs.WriteOptions{TTL: past})
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("CompareAndSwapValue with a negative expiry: %v", err)
		}
	}
	if tc, ok := f.Toucher(); ok {
		_, err := tc.Touch(ctx, "present", past)
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("Touch with a negative expiry: %v", err)
		}
	}
	if g, ok := f.GetToucher(); ok {
		_, _, err := g.GetAndTouch(ctx, "present", past)
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("GetAndTouch with a negative expiry: %v", err)
		}
	}
	if kept {
		if value, found, err := st.Get(ctx, "present"); err != nil || !found || string(value) != "v" {
			t.Errorf("a refused write changed the key: value=%q found=%v err=%v", value, found, err)
		}
	}
}

// A store that declares a default expiry declares it of every write that names
// none, and the option was checked against one: a plain Set, and only where the
// store offers an ExpirationReader. A wrapper that applied its default on Set
// and forgot it on SetMany, on a conditional write, on a swap or inside a
// transaction passed with the leak it exists to prevent still open, because no
// case asked those paths what expiry they gave.
//
// Each path here is asked only where the store offers it, and what is read back
// is the state and the remaining time, so the option holds a store to its own
// declaration rather than excusing it: a store declaring a default and giving
// none fails every one of these.
func (s *suite) testDeclaredDefaultExpiry(t *testing.T) {
	ctx := ctxOf(t)
	st := s.store(t)
	f := iqkvs.FeaturesOf(st)
	d := s.opts.DefaultExpiry

	r, ok := f.ExpirationReader()
	if !ok {
		// Declaring a default for a store that cannot say what a key's expiry
		// is leaves the declaration unchecked, and a declaration nothing checks
		// is what this option exists to avoid being.
		t.Skip("the store declares a default expiry and cannot report expiries, so nothing here can be decided")
	}
	if _, hasTTL := f.TTLWriter(); !hasTTL {
		t.Fatalf("the store declares a default expiry of %v and has no expiring write, "+
			"so no write of its own can carry one", d)
	}

	writes := []struct {
		name  string
		write func(key string) error
	}{
		{"Set", func(key string) error { return st.Set(ctx, key, []byte("v")) }},
	}
	if bw, ok := f.BatchWriter(); ok {
		writes = append(writes, struct {
			name  string
			write func(key string) error
		}{"SetMany", func(key string) error {
			return bw.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("v")}})
		}})
	}
	if ab, ok := f.AtomicBatcher(); ok {
		writes = append(writes, struct {
			name  string
			write func(key string) error
		}{"AtomicSetMany", func(key string) error {
			return ab.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("v")}})
		}})
	}
	if c, ok := f.ConditionalWriter(); ok {
		writes = append(writes, struct {
			name  string
			write func(key string) error
		}{"Create", func(key string) error {
			created, err := c.Create(ctx, key, []byte("v"), iqkvs.WriteOptions{})
			if err == nil && !created {
				return errors.New("the key was already there")
			}
			return err
		}})
	}
	if cas, ok := f.CompareAndSwapper(); ok {
		writes = append(writes, struct {
			name  string
			write func(key string) error
		}{"CompareAndSwap", func(key string) error {
			swapped, _, err := cas.CompareAndSwap(ctx, key, iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
			if err == nil && !swapped {
				return errors.New("the swap expecting an absent key did not take effect")
			}
			return err
		}})
	}
	if sw, ok := f.Swapper(); ok {
		writes = append(writes, struct {
			name  string
			write func(key string) error
		}{"Swap", func(key string) error {
			_, _, err := sw.Swap(ctx, key, []byte("v"), iqkvs.WriteOptions{})
			return err
		}})
	}
	if tr, ok := f.Transactor(); ok {
		writes = append(writes, struct {
			name  string
			write func(key string) error
		}{"TxnSet", func(key string) error {
			return tr.Txn(ctx, func(tx iqkvs.Tx) error {
				return tx.Set(key, []byte("v"), iqkvs.WriteOptions{})
			})
		}})
	}
	if counter, ok := f.Counter(); ok {
		writes = append(writes, struct {
			name  string
			write func(key string) error
		}{"Increment", func(key string) error {
			_, err := counter.Increment(ctx, key, 1, 0)
			return err
		}})
	}

	lower := d / 2
	if s.opts.Clock != nil {
		lower = d - s.desc.TTL.Resolution - time.Millisecond
	}
	for _, w := range writes {
		t.Run(w.name, func(t *testing.T) {
			key := "default-" + w.name
			if err := w.write(key); err != nil {
				t.Fatal(err)
			}
			info, err := r.Expiration(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case info.State != iqkvs.ExpirationScheduled:
				t.Errorf("a write naming no expiry to a store declaring a default of %v reported %v, "+
					"so this path stores the entry for ever", d, info.State)
			case info.Remaining < lower || info.Remaining > d+s.contract.ExpiryWait():
				t.Errorf("a write naming no expiry to a store declaring a default of %v expires in %v",
					d, info.Remaining)
			}
		})
	}
}

// A store may publish the most operations it accepts in one batch, and there
// are two honest answers to a batch larger than that. A store may refuse it,
// which is what a caller's own guard does when it is given a limit to enforce.
// Or it may split it, which is what a divisible batch is for: driver/etcd
// publishes the cluster's transaction limit and carries a longer SetMany out as
// several transactions, and the published number is then what one transaction
// holds rather than what one call accepts.
//
// What is not honest is accepting the batch and doing part of it, so this asks
// for one of the two and checks the work either way. An indivisible batch is
// the exception: it is one transaction by definition and cannot be split, so
// over the limit it must be refused.
func (s *suite) testBatchLimit(t *testing.T) {
	ctx := ctxOf(t)
	limit := s.desc.Limits.MaxBatchOps
	if limit <= 0 {
		t.Skip("the store publishes no batch limit, so there is none to hold it to")
	}
	if limit > 4096 {
		t.Skipf("the store's batch limit of %d is larger than this case will build", limit)
	}
	st := s.store(t)
	f := iqkvs.FeaturesOf(st)

	keys := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = "limit-" + strconv.Itoa(i)
		}
		return out
	}
	items := func(n int) []iqkvs.SetItem {
		out := make([]iqkvs.SetItem, n)
		for i, k := range keys(n) {
			out[i] = iqkvs.SetItem{Key: k, Value: []byte("v")}
		}
		return out
	}

	if bw, ok := f.BatchWriter(); ok {
		if err := bw.SetMany(ctx, items(limit)); err != nil {
			t.Errorf("a batch of exactly the published limit of %d was refused: %v", limit, err)
		}

		over := items(limit + 1)
		switch err := bw.SetMany(ctx, over); {
		case err == nil:
			// It was not refused, so it was split, and every item must be there.
			for _, it := range over {
				if _, found, gerr := st.Get(ctx, it.Key); gerr != nil || !found {
					t.Errorf("a batch of %d over a published limit of %d was accepted and %q "+
						"is not there: found=%v err=%v", len(over), limit, it.Key, found, gerr)
					break
				}
			}
		case errors.Is(err, iqkvs.ErrInvalidArgument), errors.Is(err, iqkvs.ErrBatchTooLarge):
			// Refused, which is the other honest answer.
		default:
			t.Errorf("a batch over the published limit of %d failed with something other than a "+
				"refusal: %v", limit, err)
		}
	}

	if br, ok := f.BatchReader(); ok {
		results, err := br.GetMany(ctx, keys(limit+1), nil)
		switch {
		case err == nil && len(results) != limit+1:
			t.Errorf("a read of %d keys over a published limit of %d returned %d results, so part "+
				"of the batch was dropped", limit+1, limit, len(results))
		case err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) && !errors.Is(err, iqkvs.ErrBatchTooLarge):
			t.Errorf("a read over the published limit of %d failed with something other than a "+
				"refusal: %v", limit, err)
		}
	}

	if ab, ok := f.AtomicBatcher(); ok {
		// An indivisible batch is one transaction and cannot be split, so this
		// one has no second answer.
		err := ab.AtomicSetMany(ctx, items(limit+1))
		if !errors.Is(err, iqkvs.ErrInvalidArgument) && !errors.Is(err, iqkvs.ErrBatchTooLarge) {
			t.Errorf("an indivisible batch of %d over a published limit of %d: %v",
				limit+1, limit, err)
		}
	}
}

// batchOf returns a batch size that fits what the store publishes, so that a
// case sending a batch of its own choosing is not failing a store for obeying
// its own descriptor.
func (s *suite) batchOf(want int) int {
	if limit := s.desc.Limits.MaxBatchOps; limit > 0 && limit < want {
		return limit
	}
	return want
}
