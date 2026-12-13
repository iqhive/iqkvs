package legacy_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/legacy"
)

// setTTL is SetTTL over an imported store, which every backend but Bigtable has.
func setTTL(t *testing.T, s iqkvs.Store, key string, value []byte, ttl time.Duration) error {
	t.Helper()
	w, ok := iqkvs.FeaturesOf(s).TTLWriter()
	if !ok {
		t.Fatal("this store cannot set an expiry")
	}
	return w.SetTTL(t.Context(), key, value, ttl)
}

func TestSetTTLKeepsItsOwnCopyOfTheValue(t *testing.T) {
	s := legacy.Import(newIncumbentMemory(nil))
	buf := []byte("first")
	if err := setTTL(t, s, "k", buf, time.Hour); err != nil {
		t.Fatal(err)
	}
	copy(buf, "XXXXX")
	if got, found, err := s.Get(t.Context(), "k"); err != nil || !found || string(got) != "first" {
		t.Errorf("after the caller reused its buffer: %q found=%v err=%v", got, found, err)
	}
}

func TestSetTTLStoresNilAsEmpty(t *testing.T) {
	s := legacy.Import(newIncumbentMemory(nil))
	if err := setTTL(t, s, "k", nil, time.Hour); err != nil {
		t.Fatal(err)
	}
	if got, found, err := s.Get(t.Context(), "k"); err != nil || !found || len(got) != 0 {
		t.Errorf("a nil value came back as %q found=%v err=%v", got, found, err)
	}
}

// expireFails refuses an expiry while failing is set, with an error nothing
// recognises.
type expireFails struct {
	*incumbentMemory
	failing bool
}

func (e *expireFails) StorageExpire(k string, seconds int) error {
	if e.failing {
		return newAPIError(500, "KVSMemory", "unavailable")
	}
	return e.incumbentMemory.StorageExpire(k, seconds)
}

func assertAmbiguous(t *testing.T, err error) {
	t.Helper()
	if !iqkvs.IsAmbiguous(err) {
		t.Errorf("the value was stored and the error does not say so: %v", err)
	}
	var op *iqkvs.OpError
	if !errors.As(err, &op) || op.Retry != iqkvs.RetryUnsafe {
		t.Errorf("the error does not say that a retry is unsafe: %v", err)
	}
}

func TestAnExpiryThatFailsAfterItsSaveIsAmbiguous(t *testing.T) {
	ctx := t.Context()
	increment := func(t *testing.T, s iqkvs.Store, ttl time.Duration) (int64, error) {
		t.Helper()
		c, ok := iqkvs.FeaturesOf(s).Counter()
		if !ok {
			t.Fatal("this store has no counter")
		}
		return c.Increment(ctx, "k", 1, ttl)
	}

	t.Run("SetTTL", func(t *testing.T) {
		s := legacy.Import(&expireFails{newIncumbentMemory(nil), true})
		assertAmbiguous(t, setTTL(t, s, "k", []byte("v"), time.Hour))
		if _, found, err := s.Get(ctx, "k"); err != nil || !found {
			t.Fatalf("the save did not happen, so this proves nothing: found=%v err=%v", found, err)
		}
	})

	t.Run("IncrementThatCreates", func(t *testing.T) {
		s := legacy.Import(&expireFails{newIncumbentMemory(nil), true})
		_, err := increment(t, s, time.Hour)
		assertAmbiguous(t, err)
	})

	t.Run("IncrementThatRestores", func(t *testing.T) {
		g := &expireFails{newIncumbentMemory(nil), false}
		s := legacy.Import(g)
		if err := setTTL(t, s, "k", []byte("1"), time.Hour); err != nil {
			t.Fatal(err)
		}
		g.failing = true
		_, err := increment(t, s, 0)
		assertAmbiguous(t, err)
	})

	// The save that succeeded cleared the first expiry, so nothing may put it
	// back on the value that replaced it.
	t.Run("TheEarlierExpiryIsForgotten", func(t *testing.T) {
		now := time.Unix(1_800_000_000, 0)
		g := &expireFails{newIncumbentMemory(func() time.Time { return now }), false}
		s := legacy.Import(g)
		if err := setTTL(t, s, "k", []byte("1"), time.Minute); err != nil {
			t.Fatal(err)
		}
		g.failing = true
		assertAmbiguous(t, setTTL(t, s, "k", []byte("5"), time.Hour))
		g.failing = false
		if _, err := increment(t, s, 0); err != nil {
			t.Fatal(err)
		}
		now = now.Add(2 * time.Minute)
		if _, found, err := s.Get(ctx, "k"); err != nil || !found {
			t.Errorf("the replaced value went at the first value's expiry: found=%v err=%v", found, err)
		}
	})
}

// redisStyleExpire is KVSRedis' expiry: storage_redis.go:198 looks only at
// EXPIRE's error, and EXPIRE reports an absent key as a zero, and deletes the
// key for a number of seconds at or below zero.
type redisStyleExpire struct {
	redisStyleMiss
	sent []int
}

func (r *redisStyleExpire) StorageExpire(k string, seconds int) error {
	r.sent = append(r.sent, seconds)
	if seconds <= 0 {
		return r.StorageDelete(k)
	}
	if err := r.redisStyleMiss.StorageExpire(k, seconds); err != nil && !legacy.IsIncumbentMiss(err) {
		return err
	}
	return nil
}

func newRedisStyle(now func() time.Time) *redisStyleExpire {
	return &redisStyleExpire{redisStyleMiss: redisStyleMiss{newIncumbentMemory(now)}}
}

func TestTouchOverRedisReportsAnAbsentKey(t *testing.T) {
	for _, b := range []legacy.Backend{legacy.BackendRedis, legacy.BackendUnknown} {
		t.Run(b.String(), func(t *testing.T) {
			ctx := t.Context()
			now := time.Unix(1_800_000_000, 0)
			g := newRedisStyle(func() time.Time { return now })
			s := legacy.Import(g, legacy.WithIncumbentBackend(b))
			toucher, ok := iqkvs.FeaturesOf(s).Toucher()
			if !ok {
				t.Fatal("this store cannot touch")
			}

			if found, err := toucher.Touch(ctx, "k", time.Minute); err != nil || found {
				t.Errorf("Touch of an absent key: found=%v err=%v", found, err)
			}
			if len(g.sent) != 0 {
				t.Errorf("an expiry of %v seconds was sent for an absent key", g.sent)
			}

			// A deadline remembered for the absent key would be put on this
			// counter, which another process creates, by the increment.
			if err := g.StorageSave("k", []byte("1")); err != nil {
				t.Fatal(err)
			}
			c, _ := iqkvs.FeaturesOf(s).Counter()
			if _, err := c.Increment(ctx, "k", 1, 0); err != nil {
				t.Fatal(err)
			}
			if len(g.sent) != 0 {
				t.Errorf("the increment put an expiry of %v seconds on a key that had none", g.sent)
			}

			if found, err := toucher.Touch(ctx, "k", time.Minute); err != nil || !found {
				t.Errorf("Touch of a key that is there: found=%v err=%v", found, err)
			}
			now = now.Add(2 * time.Minute)
			if _, found, err := s.Get(ctx, "k"); err != nil || found {
				t.Errorf("the touched key outlived its expiry: found=%v err=%v", found, err)
			}
		})
	}
}

// TestALongExpiryNeverBecomesAnEarlyOne: the count of seconds wrapped to a
// negative one, which EXPIRE reads as a request to delete.
func TestALongExpiryNeverBecomesAnEarlyOne(t *testing.T) {
	for _, ttl := range []time.Duration{math.MaxInt64, (math.MaxInt32 + 1) * time.Second} {
		g := newRedisStyle(nil)
		s := legacy.Import(g, legacy.WithIncumbentBackend(legacy.BackendRedis))
		if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := setTTL(t, s, "k", []byte("w"), ttl); !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("SetTTL(%v) returned %v, want ErrInvalidTTL", ttl, err)
		}
		if got, found, err := s.Get(t.Context(), "k"); err != nil || !found || string(got) != "v" {
			t.Errorf("after the refused expiry: %q found=%v err=%v", got, found, err)
		}
		if len(g.sent) != 0 {
			t.Errorf("SetTTL(%v) sent an expiry of %v seconds", ttl, g.sent)
		}
	}

	g := newRedisStyle(nil)
	s := legacy.Import(g, legacy.WithIncumbentBackend(legacy.BackendRedis))
	if err := setTTL(t, s, "k", []byte("v"), math.MaxInt32*time.Second); err != nil {
		t.Fatal(err)
	}
	if len(g.sent) != 1 || g.sent[0] != math.MaxInt32 {
		t.Errorf("the longest expiry was sent as %v seconds", g.sent)
	}
}
