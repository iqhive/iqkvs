package sqlkvtest

import (
	"context"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item24BatchTTL is item 24: a batch item with an expiry reads
// ExpirationScheduled and lapses; one without stays persistent.
//
// Both kinds sit in one batch, through SetMany and AtomicSetMany, and each
// is written over a key of the other kind, because a batch's upsert must
// write the deadline as well as the value: one that keeps the old row's
// deadline leaves a key written without an expiry to lapse, and one written
// with an expiry over a persistent key never lapsing. The deadline read
// back is the item's own, to the precision the store reports.
func item24BatchTTL(t *testing.T, s Subject) {
	st, clock := s.open(t)
	f := iqkvs.FeaturesOf(st)
	er, ok := f.ExpirationReader()
	ttlw, okw := f.TTLWriter()
	if !ok || !okw {
		t.Skip("item 24: the store offers no expiry")
	}
	type writer struct {
		name string
		set  func(ctx context.Context, items []iqkvs.SetItem) error
	}
	var writers []writer
	if bw, ok := f.BatchWriter(); ok {
		writers = append(writers, writer{"SetMany", bw.SetMany})
	}
	if ab, ok := f.AtomicBatcher(); ok {
		writers = append(writers, writer{"AtomicSetMany", ab.AtomicSetMany})
	}
	if len(writers) == 0 {
		t.Skip("item 24: the store offers no batch write")
	}
	ctx := testutil.CleanupContext(t)
	const ttl = time.Minute
	for _, w := range writers {
		lapsing, kept := "item24-"+w.name+"-lapsing", "item24-"+w.name+"-kept"
		// Each key starts as the other kind.
		if err := st.Set(ctx, lapsing, []byte("persistent before")); err != nil {
			t.Fatal(err)
		}
		if err := ttlw.SetTTL(ctx, kept, []byte("expiring before"), 2*time.Second); err != nil {
			t.Fatal(err)
		}
		if err := w.set(ctx, []iqkvs.SetItem{
			{Key: lapsing, Value: []byte("lapses"), TTL: ttl},
			{Key: kept, Value: []byte("stays")},
			{Key: lapsing + "-new", Value: []byte("lapses"), TTL: ttl},
			{Key: kept + "-new", Value: []byte("stays")},
		}); err != nil {
			t.Fatalf("item 24: %s of items with and without an expiry: %v", w.name, err)
		}
		for _, k := range []string{lapsing, lapsing + "-new"} {
			info, err := er.Expiration(ctx, k)
			if err != nil {
				t.Fatal(err)
			}
			slack := max(info.Precision, time.Second)
			if info.State != iqkvs.ExpirationScheduled || info.Remaining > ttl+slack || info.Remaining < ttl-slack {
				t.Errorf("item 24: %s: an item with an expiry of %v reads %v with %v remaining", w.name, ttl, info.State, info.Remaining)
			}
		}
		for _, k := range []string{kept, kept + "-new"} {
			if info, err := er.Expiration(ctx, k); err != nil || info.State != iqkvs.ExpirationPersistent {
				t.Errorf("item 24: %s: an item without an expiry reads %v, %v", w.name, info.State, err)
			}
		}
	}
	clock.Advance(ttl + 2*time.Second)
	for _, w := range writers {
		lapsing, kept := "item24-"+w.name+"-lapsing", "item24-"+w.name+"-kept"
		for _, k := range []string{lapsing, lapsing + "-new"} {
			if _, found, err := st.Get(ctx, k); err != nil || found {
				t.Errorf("item 24: %s: an item whose expiry has passed: found=%v err=%v", w.name, found, err)
			}
			if info, err := er.Expiration(ctx, k); err != nil || info.State != iqkvs.ExpirationMissing {
				t.Errorf("item 24: %s: an item whose expiry has passed reads %v, %v", w.name, info.State, err)
			}
		}
		for _, k := range []string{kept, kept + "-new"} {
			if v, found, err := st.Get(ctx, k); err != nil || !found || string(v) != "stays" {
				t.Errorf("item 24: %s: an item without an expiry, past the other's: found=%v err=%v", w.name, found, err)
			}
		}
	}
	CheckInvariants(t, s, st)
}
