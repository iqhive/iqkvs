package memory_test

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// disabledStores are the four front ends built with expiry disabled.
func disabledStores() []struct {
	name  string
	build func() iqkvs.Store
} {
	cfg := func() memory.Config {
		return memory.Config{Expiration: memory.ExpirationConfig{Disabled: true}}
	}
	bounded := func() memory.Config {
		c := cfg()
		c.MaxEntries = 1 << 12
		return c
	}
	return []struct {
		name  string
		build func() iqkvs.Store
	}{
		{"read-mostly", func() iqkvs.Store { return memory.NewReadMostly(cfg()) }},
		{"balanced", func() iqkvs.Store { return memory.NewBalanced(cfg()) }},
		{"read-mostly cache", func() iqkvs.Store { return memory.NewReadMostlyCache(bounded()) }},
		{"balanced cache", func() iqkvs.Store { return memory.NewBalancedCache(bounded()) }},
	}
}

// A store built with expiry disabled took an expiry, kept the entry for ever
// and advertised no expiry at all, so the descriptor and the methods gave
// different answers about the same store. That is the defect iqkvs.DefaultTTL
// fell into: it asked for a SetTTL method, found one, and made every write
// permanent. A configuration that turns a feature off is a refusal, which is
// what the generic store in memory/generic has always done.
func TestExpiryDisabledRefusesEveryExpiryAndOffersNone(t *testing.T) {
	for _, st := range disabledStores() {
		t.Run(st.name, func(t *testing.T) {
			s := st.build()
			t.Cleanup(func() { _ = iqkvs.Close(s) })
			ctx := t.Context()

			if iqkvs.Inspect(s).Capabilities.Has(iqkvs.CapTTL) {
				t.Fatal("this store advertises expiry, so the test would prove nothing")
			}
			if err := iqkvs.CheckDescriptorConsistency(s); err != nil {
				t.Errorf("the descriptor and the method set disagree: %v", err)
			}
			f := iqkvs.FeaturesOf(s)
			if _, ok := f.TTLWriter(); ok {
				t.Error("the feature set offers an expiring write")
			}
			for name, offered := range map[string]bool{
				"Toucher":          featureOffered(f.Toucher),
				"Persister":        featureOffered(f.Persister),
				"GetToucher":       featureOffered(f.GetToucher),
				"ExpirationReader": featureOffered(f.ExpirationReader),
			} {
				if offered {
					t.Errorf("the feature set offers %s, whose every call refuses", name)
				}
			}

			const ttl = time.Minute
			refusals := map[string]error{
				"SetTTL":              s.(iqkvs.TTLWriter).SetTTL(ctx, "k", []byte("v"), ttl),
				"Touch":               errOf2(s.(iqkvs.Toucher).Touch(ctx, "k", ttl)),
				"GetAndTouch":         errOf3(s.(iqkvs.GetToucher).GetAndTouch(ctx, "k", ttl)),
				"Increment":           errOf2(s.(iqkvs.Counter).Increment(ctx, "n", 1, ttl)),
				"Create":              errOf2(s.(iqkvs.ConditionalWriter).Create(ctx, "c", []byte("v"), iqkvs.WriteOptions{TTL: ttl})),
				"Replace":             errOf2(s.(iqkvs.ConditionalWriter).Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{TTL: ttl})),
				"Swap":                errOf3(s.(iqkvs.Swapper).Swap(ctx, "k", []byte("v"), iqkvs.WriteOptions{TTL: ttl})),
				"CompareAndSwap":      errOf3(s.(iqkvs.CompareAndSwapper).CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{TTL: ttl})),
				"CompareAndSwapValue": errOf2(s.(iqkvs.ValueCompareAndSwapper).CompareAndSwapValue(ctx, "k", []byte("v"), []byte("w"), iqkvs.WriteOptions{TTL: ttl})),
				"SetMany": s.(iqkvs.BatchWriter).SetMany(ctx, []iqkvs.SetItem{
					{Key: "b", Value: []byte("v"), TTL: ttl},
				}),
			}
			for name, err := range refusals {
				if !errors.Is(err, iqkvs.ErrUnsupported) {
					t.Errorf("%s took an expiry on a store that keeps none: %v", name, err)
				}
			}

			// The same calls without an expiry are ordinary writes and must
			// still work, since the refusal is about the deadline and not about
			// the method.
			if err := s.Set(ctx, "k", []byte("v")); err != nil {
				t.Errorf("a write with no expiry was refused: %v", err)
			}
			if _, err := s.(iqkvs.Counter).Increment(ctx, "n", 1, 0); err != nil {
				t.Errorf("a counter with no expiry was refused: %v", err)
			}
		})
	}
}

// The suite is what decides whether the refusals above left a store that still
// keeps the rest of the contract, and it is run without
// AllowDeclaredUnsupported, which is the option that would hide exactly the
// disagreement this configuration used to have.
func TestExpiryDisabledConformance(t *testing.T) {
	for _, st := range disabledStores() {
		t.Run(st.name, func(t *testing.T) {
			kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
				s := st.build()
				tb.Cleanup(func() { _ = iqkvs.Close(s) })
				return s
			})
		})
	}
}

func featureOffered[T any](get func() (T, bool)) bool {
	_, ok := get()
	return ok
}

func errOf2[A any](_ A, err error) error { return err }

func errOf3[A, B any](_ A, _ B, err error) error { return err }
