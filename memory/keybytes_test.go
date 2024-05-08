package memory_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// sizingStore is the shape the two cases below need from a front end.
type sizingStore interface {
	Set(ctx context.Context, key string, value []byte) error
	SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Len(ctx context.Context) (int64, error)
	Bytes(ctx context.Context) (int64, error)
	Stats() iqkvs.Stats
	Close() error
}

// sizingCase is one engine kind built through one front end, over a clock the
// test may drive.
type sizingCase struct {
	name  string
	store sizingStore
	clock *kvtest.Clock
}

// sizingCases builds every engine kind that can serve, through both front ends.
//
// build is handed each case's own clock along with the configuration the case
// starts from, so that a case which needs something other than the default says
// which field it changed and why in its own comment rather than having it
// hidden here. A case that changes nothing gets the configuration a caller who
// configures nothing gets, clock included.
func sizingCases(t *testing.T, build func(memory.Config, *kvtest.Clock) memory.Config) []sizingCase {
	t.Helper()

	var out []sizingCase
	for _, kind := range memory.EngineKinds() {
		for _, fe := range []struct {
			name string
			role memory.EngineKind
			open func(memory.Config) sizingStore
		}{
			{"read-mostly", memory.EngineCOW, func(c memory.Config) sizingStore { return memory.NewReadMostly(c) }},
			{"balanced", memory.EngineStriped, func(c memory.Config) sizingStore { return memory.NewBalanced(c) }},
		} {
			clock := kvtest.NewClock()
			cfg := build(memory.Config{Engine: kind}, clock)
			if cfg.Validate(memory.EngineStriped) != nil {
				// The kind discards entries, so it must be told what to
				// discard and how much to hold. Which kind that is comes from
				// Validate rather than from a name written here, so a second
				// evicting candidate is covered on the day it is registered.
				cfg.Eviction = memory.EvictionPolicies()[0]
				cfg.MaxEntries = 4096
			}
			if cfg.Validate(fe.role) != nil {
				// Not every kind can serve every role; the role's own tests
				// cover which, and this one covers the ones that can.
				continue
			}
			s := fe.open(cfg)
			t.Cleanup(func() { _ = s.Close() })
			out = append(out, sizingCase{name: kind.String() + "/" + fe.name, store: s, clock: clock})
		}
	}
	if len(out) == 0 {
		t.Fatal("no engine kind could be built, so nothing was checked")
	}
	return out
}

// The keys are reported as keys and the values as values.
//
// The seam handed the front end one total for both, and the front end put it in
// ValueBytes and left KeyBytes at zero, so a caller sizing a cache of values was
// given the keys as well and a caller reading KeyBytes was given nothing at all
// by a store holding a hundred entries. Every kind is asked through both front
// ends, because the total came from the table and each table keeps its own
// counters.
//
// The keys and the values are different sizes here, and neither total is a
// multiple of the other, so a store that reported the sum in either field, or
// the same number in both, is caught by the number rather than by luck.
// Store.Bytes is asked in the same state, because it is the one number a caller
// gets from the portable interface and it has to be the whole of what is held.
//
// Everything is the default configuration: the defect was in the accounting and
// not in anything a setting reaches.
func TestAStoreReportsItsKeysAndItsValuesApart(t *testing.T) {
	const entries = 100
	ctx := context.Background()

	var wantKeys, wantValues int64
	for i := range entries {
		wantKeys += int64(len("key-" + strconv.Itoa(i)))
		wantValues += int64(len("value-" + strconv.Itoa(i)))
	}

	for _, tc := range sizingCases(t, func(c memory.Config, _ *kvtest.Clock) memory.Config { return c }) {
		t.Run(tc.name, func(t *testing.T) {
			for i := range entries {
				key := "key-" + strconv.Itoa(i)
				if err := tc.store.Set(ctx, key, []byte("value-"+strconv.Itoa(i))); err != nil {
					t.Fatal(err)
				}
			}

			st := tc.store.Stats()
			if st.KeyBytes != wantKeys {
				t.Errorf("KeyBytes = %d for %d entries whose keys come to %d bytes: a caller reading "+
					"this field gets nothing from a store that is holding keys", st.KeyBytes, entries, wantKeys)
			}
			if st.ValueBytes != wantValues {
				t.Errorf("ValueBytes = %d for %d entries whose values come to %d bytes: a caller "+
					"sizing a cache of values against this is sizing it against the keys as well",
					st.ValueBytes, entries, wantValues)
			}
			if got, err := tc.store.Bytes(ctx); err != nil || got != wantKeys+wantValues {
				t.Errorf("Bytes = %d, %v, want %d: the one number is the whole of what is held",
					got, err, wantKeys+wantValues)
			}
		})
	}
}

// Both byte totals count what the store is physically holding, which is what
// Entries counts and not what Len counts.
//
// An entry whose deadline has passed and which no sweep has reached is invisible
// to every operation and its key and its value are still in memory. A store that
// filtered either total by the deadline would report nothing while holding
// everything, and a caller watching for the memory to come back would see it
// return at the moment the deadline passed rather than at the moment the
// sweeper reclaimed it.
//
// Two settings here are not the default and both are the state under
// examination: an injected clock puts the entry past its deadline at an instant
// this test chooses, and a sweep interval of an hour means no pass can have run,
// so the entry is still physically there when the totals are read.
func TestTheByteTotalsCountWhatTheStoreHoldsAndNotWhatAReadSees(t *testing.T) {
	const (
		key   = "temporary"
		value = "value"
	)
	ctx := context.Background()

	cases := sizingCases(t, func(c memory.Config, clock *kvtest.Clock) memory.Config {
		c.Clock = clockAdapter{clock}
		c.Expiration = memory.ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour}
		return c
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.store.SetTTL(ctx, key, []byte(value), time.Minute); err != nil {
				t.Fatal(err)
			}
			st := tc.store.Stats()
			if st.KeyBytes != int64(len(key)) || st.ValueBytes != int64(len(value)) {
				t.Fatalf("with the entry live the store reports %d bytes of keys and %d of values, "+
					"want %d and %d", st.KeyBytes, st.ValueBytes, len(key), len(value))
			}

			tc.clock.Advance(2 * time.Minute)

			if n, err := tc.store.Len(ctx); err != nil || n != 0 {
				t.Fatalf("Len = %d, %v past the deadline; an expired entry is invisible, so this "+
					"store is not in the state this test is about", n, err)
			}
			st = tc.store.Stats()
			if st.Entries != 1 {
				t.Fatalf("Entries = %d with the entry past its deadline and no sweep run, want 1: "+
					"something reclaimed it and there is nothing left to check", st.Entries)
			}
			if st.KeyBytes != int64(len(key)) || st.ValueBytes != int64(len(value)) {
				t.Errorf("with the entry past its deadline and no sweep run the store reports %d "+
					"bytes of keys and %d of values, want %d and %d: the bytes are still held",
					st.KeyBytes, st.ValueBytes, len(key), len(value))
			}
			if got, err := tc.store.Bytes(ctx); err != nil || got != int64(len(key)+len(value)) {
				t.Errorf("Bytes = %d, %v with the entry past its deadline, want %d: the one number "+
					"is the size of what is held", got, err, len(key)+len(value))
			}
		})
	}
}
