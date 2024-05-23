package kvtest

import (
	"errors"
	"github.com/iqhive/iqkvs"
	"testing"
	"time"
)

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

// WithDefaultExpiry declares that the store gives a write naming no expiry one
// of d, so that the case about plain writes checks for that expiry rather than
// for none.
func WithDefaultExpiry(d time.Duration) Option {
	return func(o *Options) { o.DefaultExpiry = d }
}
