package wrappers_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// A capability covers several interfaces: expiry covers five, batches two,
// versions three and enumeration two. A store may have some of a group and not
// the rest, and it is then consistent and legitimate: the capability is implied
// by the interfaces present, and the suite exercises what it finds.
//
// A wrapper built with FeatureSet.Without alone is not, because Without works a
// capability at a time. Over such a store it offers the missing members, each
// refusing on every call, and neither iqkvs.CheckDescriptorConsistency nor any
// check in this repository can see it: one compares capability bits, and the
// others ask a store what it can do rather than asking a feature set whether
// every interface it hands out works.
//
// These three stores are what the table needs to see it. Every store in this
// repository has whole groups, so without them the gate passes whatever a
// wrapper does with the parts of one.

// partialBase is the ordinary part of a store with an incomplete group.
type partialBase struct {
	inner iqkvs.Store
	desc  iqkvs.Descriptor
}

func (p partialBase) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return p.inner.Get(ctx, key)
}

func (p partialBase) Set(ctx context.Context, key string, value []byte) error {
	return p.inner.Set(ctx, key, value)
}

func (p partialBase) Delete(ctx context.Context, key string) error {
	return p.inner.Delete(ctx, key)
}

func (p partialBase) Close() error { return iqkvs.Close(p.inner) }

func (p partialBase) Descriptor() iqkvs.Descriptor { return p.desc }

// partialDescriptor describes a store that keeps only some of what the store
// underneath offers, so that its descriptor and its method set agree.
func partialDescriptor(inner iqkvs.Store, keep iqkvs.Capability) iqkvs.Descriptor {
	return iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "partial",
		Drop:    everyInterfaceImplied() &^ keep,
	})
}

// everyInterfaceImplied is the set of capabilities a method set can imply.
//
// The core keeps the same list unexported and the wrapper gate's own withheld()
// carries most of it; a bit this misses is a bit a partial store would keep in
// its descriptor with no method for it, which TestEveryInnerStoreIsHonest
// reports rather than letting through.
func everyInterfaceImplied() iqkvs.Capability {
	return iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter |
		iqkvs.CapSwap | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapLen | iqkvs.CapBytes |
		iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapTxn | iqkvs.CapView | iqkvs.CapImage |
		iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen
}

// expiringWriteOnly has SetTTL and nothing else of the expiry group: no Touch,
// no Persist, no GetAndTouch, no Expiration. Memcached's text protocol is this
// shape.
type expiringWriteOnly struct{ partialBase }

func newExpiringWriteOnly(inner iqkvs.Store) *expiringWriteOnly {
	return &expiringWriteOnly{partialBase{inner: inner, desc: partialDescriptor(inner, iqkvs.CapTTL)}}
}

func (s *expiringWriteOnly) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := iqkvs.FeaturesOf(s.inner).TTLWriter()
	if !ok {
		return iqkvs.ErrUnsupported
	}
	return w.SetTTL(ctx, key, value, ttl)
}

// batchReadOnly reads in batches and cannot write in them, which a store with a
// pipelined read path and no multi-write has.
type batchReadOnly struct{ partialBase }

func newBatchReadOnly(inner iqkvs.Store) *batchReadOnly {
	return &batchReadOnly{partialBase{inner: inner, desc: partialDescriptor(inner, iqkvs.CapBatch)}}
}

func (s *batchReadOnly) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	br, ok := iqkvs.FeaturesOf(s.inner).BatchReader()
	if !ok {
		return nil, iqkvs.ErrUnsupported
	}
	return br.GetMany(ctx, keys, dst)
}

// iteratorOnly enumerates through an iterator and has no sequence, which is the
// other half of the scan group and the shape a wrapper building its enumeration
// on the sequence alone cannot serve.
type iteratorOnly struct{ partialBase }

func newIteratorOnly(inner iqkvs.Store) *iteratorOnly {
	return &iteratorOnly{partialBase{inner: inner, desc: partialDescriptor(inner, iqkvs.CapScan)}}
}

func (s *iteratorOnly) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	f := iqkvs.FeaturesOf(s.inner)
	if is, ok := f.IteratorScanner(); ok {
		return is.NewIterator(ctx, o)
	}
	sc, ok := f.Scanner()
	if !ok {
		return nil, iqkvs.ErrUnsupported
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(sc.Scan(ctx, o)), nil
}

// Every wrapper must be honest over a store with part of a group, and what
// makes that checkable is the feature set rather than the descriptor: an
// interface offered there must work, because a caller who takes one has been
// told it will.
func TestNoWrapperOffersAnInterfaceTheStoreUnderneathCannotServe(t *testing.T) {
	partials := []struct {
		name  string
		build func(iqkvs.Store) iqkvs.Store
	}{
		{"ExpiringWriteOnly", func(in iqkvs.Store) iqkvs.Store { return newExpiringWriteOnly(in) }},
		{"BatchReadOnly", func(in iqkvs.Store) iqkvs.Store { return newBatchReadOnly(in) }},
		{"IteratorOnly", func(in iqkvs.Store) iqkvs.Store { return newIteratorOnly(in) }},
	}

	for _, p := range partials {
		for _, r := range rows() {
			t.Run(p.name+"/"+r.label(), func(t *testing.T) {
				t.Parallel()
				clock := kvtest.NewClock()
				fake := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
				t.Cleanup(func() { _ = iqkvs.Close(fake) })
				inner := p.build(fake)

				if err := iqkvs.CheckDescriptorConsistency(inner); err != nil {
					t.Fatalf("the partial store is not honest on its own, so nothing below "+
						"would be about the wrapper: %v", err)
				}
				st, err := r.build(func() iqkvs.Store { return inner })
				if err != nil {
					if r.needs != 0 && !iqkvs.Caps(inner).Has(r.needs) {
						t.Skipf("the constructor refuses a store without %v, as it documents", r.needs)
					}
					t.Fatalf("building %s: %v", r.label(), err)
				}

				if err := iqkvs.CheckDescriptorConsistency(st); err != nil {
					t.Errorf("%s over %s: %v", r.label(), p.name, err)
				}
				features := iqkvs.FeaturesOf(st)
				for _, o := range offeredInterfaces() {
					offered, err := o.take(t.Context(), features)
					if offered && errors.Is(err, iqkvs.ErrUnsupported) {
						t.Errorf("%s over %s hands out %s and then refuses it: %v",
							r.label(), p.name, o.name, err)
					}
				}
			})
		}
	}
}

// offer is one interface a feature set hands out, and a call that decides
// whether taking it was worth anything.
//
// Whether the store underneath has the same interface is the wrong question,
// because a wrapper may compose one it does not have: emulate.Wrap is built to
// do exactly that, and a store that reads in batches by calling Get in a loop
// is serving the interface rather than pretending to. The question this asks
// instead is the caller's: a method reached through the feature set must do
// something other than refuse.
type offer struct {
	name string
	// take reports whether the set hands this interface out, and probes it.
	// The probe returns the error the call made, and nil when the interface is
	// not offered at all.
	take func(context.Context, iqkvs.FeatureSet) (offered bool, err error)
}

// offeredInterfaces lists what a feature set hands out, with one call each.
//
// The calls are the cheapest that reach the implementation: what they return is
// of no interest, and a refusal is what a wrapper answers with when it is
// holding an interface with nothing behind it.
func offeredInterfaces() []offer {
	const key = "wrappers-probe"
	value := []byte("v")

	return []offer{
		{"TTLWriter", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			w, ok := f.TTLWriter()
			if !ok {
				return false, nil
			}
			return true, w.SetTTL(ctx, key, value, time.Hour)
		}},
		{"Toucher", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			t, ok := f.Toucher()
			if !ok {
				return false, nil
			}
			_, err := t.Touch(ctx, key, time.Hour)
			return true, err
		}},
		{"Persister", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			p, ok := f.Persister()
			if !ok {
				return false, nil
			}
			_, err := p.Persist(ctx, key)
			return true, err
		}},
		{"GetToucher", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			g, ok := f.GetToucher()
			if !ok {
				return false, nil
			}
			_, _, err := g.GetAndTouch(ctx, key, time.Hour)
			return true, err
		}},
		{"ExpirationReader", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			r, ok := f.ExpirationReader()
			if !ok {
				return false, nil
			}
			_, err := r.Expiration(ctx, key)
			return true, err
		}},
		{"BatchReader", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			b, ok := f.BatchReader()
			if !ok {
				return false, nil
			}
			_, err := b.GetMany(ctx, []string{key}, nil)
			return true, err
		}},
		{"BatchWriter", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			b, ok := f.BatchWriter()
			if !ok {
				return false, nil
			}
			return true, b.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: value}})
		}},
		{"AtomicBatcher", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			b, ok := f.AtomicBatcher()
			if !ok {
				return false, nil
			}
			return true, b.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: key, Value: value}})
		}},
		{"VersionedReader", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			r, ok := f.VersionedReader()
			if !ok {
				return false, nil
			}
			_, _, err := r.GetVersioned(ctx, key)
			return true, err
		}},
		{"CompareAndSwapper", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			c, ok := f.CompareAndSwapper()
			if !ok {
				return false, nil
			}
			_, _, err := c.CompareAndSwap(ctx, key, iqkvs.Version{}, value, iqkvs.WriteOptions{})
			return true, err
		}},
		{"NumericVersion", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			n, ok := f.NumericVersion()
			if !ok {
				return false, nil
			}
			_, _, err := n.Revision(ctx, key)
			return true, err
		}},
		{"ValueCompareAndSwapper", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			c, ok := f.ValueCompareAndSwapper()
			if !ok {
				return false, nil
			}
			_, err := c.CompareAndSwapValue(ctx, key, value, value, iqkvs.WriteOptions{})
			return true, err
		}},
		{"Counter", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			c, ok := f.Counter()
			if !ok {
				return false, nil
			}
			_, err := c.Increment(ctx, "wrappers-probe-n", 1, 0)
			return true, err
		}},
		{"Swapper", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			sw, ok := f.Swapper()
			if !ok {
				return false, nil
			}
			_, _, err := sw.Swap(ctx, key, value, iqkvs.WriteOptions{})
			return true, err
		}},
		{"Viewer", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			v, ok := f.Viewer()
			if !ok {
				return false, nil
			}
			_, err := v.View(ctx, key, func([]byte) error { return nil })
			return true, err
		}},
		{"Watcher", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			w, ok := f.Watcher()
			if !ok {
				return false, nil
			}
			watchCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			for _, err := range w.Watch(watchCtx, iqkvs.WatchOptions{Prefix: key}) {
				return true, err
			}
			return true, nil
		}},
		{"Sizer", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			sz, ok := f.Sizer()
			if !ok {
				return false, nil
			}
			_, err := sz.Len(ctx)
			return true, err
		}},
		{"Clearer", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			c, ok := f.Clearer()
			if !ok {
				return false, nil
			}
			return true, c.Clear(ctx)
		}},
		{"Flusher", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			fl, ok := f.Flusher()
			if !ok {
				return false, nil
			}
			return true, fl.Flush(ctx)
		}},
		{"Transactor", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			tx, ok := f.Transactor()
			if !ok {
				return false, nil
			}
			return true, tx.Txn(ctx, func(iqkvs.Tx) error { return nil })
		}},
		{"Imager", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			im, ok := f.Imager()
			if !ok {
				return false, nil
			}
			return true, im.SaveImage(ctx, io.Discard)
		}},
		{"PrefixDeleter", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			pd, ok := f.PrefixDeleter()
			if !ok {
				return false, nil
			}
			return true, pd.DeletePrefix(ctx, "wrappers-probe-prefix")
		}},
		{"PrefixCounter", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			pc, ok := f.PrefixCounter()
			if !ok {
				return false, nil
			}
			_, err := pc.LenPrefix(ctx, "wrappers-probe-prefix")
			return true, err
		}},
		{"StringWriter", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			sw, ok := f.StringWriter()
			if !ok {
				return false, nil
			}
			return true, sw.SetString(ctx, key, "v")
		}},
		{"ImmutableReader", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			r, ok := f.ImmutableReader()
			if !ok {
				return false, nil
			}
			_, _, err := r.GetString(ctx, key)
			return true, err
		}},
		{"AppendReader", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			r, ok := f.AppendReader()
			if !ok {
				return false, nil
			}
			_, _, err := r.Append(ctx, key, nil)
			return true, err
		}},
		{"Scanner", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			sc, ok := f.Scanner()
			if !ok {
				return false, nil
			}
			for _, err := range sc.Keys(ctx, iqkvs.ScanOptions{Limit: 1}) {
				return true, err
			}
			return true, nil
		}},
		{"IteratorScanner", func(ctx context.Context, f iqkvs.FeatureSet) (bool, error) {
			is, ok := f.IteratorScanner()
			if !ok {
				return false, nil
			}
			it, err := is.NewIterator(ctx, iqkvs.ScanOptions{Limit: 1})
			if err != nil {
				return true, err
			}
			return true, it.Close()
		}},
	}
}
