package memory_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// describedStore is what every constructor in this package returns, as far as
// these tests need it.
type describedStore interface {
	iqkvs.Store
	Descriptor() iqkvs.Descriptor
	Close() error
}

// scanRefusalStores builds every store a caller can get from this package: each
// engine kind in each role it can serve, the same kind again with ordered scans
// asked for where the kind can keep an order, and both cache constructors.
//
// Every kind rather than the defaults, because the claims these tests hold the
// enumeration to come from the table's traits, and a front end that asked the
// right question of one table and the wrong one of another would pass at the
// defaults.
func scanRefusalStores(t *testing.T) map[string]func() describedStore {
	t.Helper()
	stores := map[string]func() describedStore{
		"read-mostly cache": func() describedStore { return memory.NewReadMostlyCache(memory.Config{}) },
		"balanced cache":    func() describedStore { return memory.NewBalancedCache(memory.Config{}) },
	}
	for _, kind := range memory.EngineKinds() {
		for _, ordered := range []bool{false, true} {
			cfg := configFor(kind, kvtest.NewClock())
			cfg.OrderedScan = ordered
			name := kind.String()
			if ordered {
				name += " ordered"
			}
			if cfg.Validate(memory.EngineCOW) == nil {
				stores[name+" read-mostly"] = func() describedStore { return memory.NewReadMostly(cfg) }
			}
			if cfg.Validate(memory.EngineStriped) == nil {
				stores[name+" balanced"] = func() describedStore { return memory.NewBalanced(cfg) }
			}
		}
	}
	return stores
}

// scanRefusalRow is one option a store may or may not be able to serve, with
// the field of its scan descriptor that says which.
type scanRefusalRow struct {
	name    string
	claimed func(iqkvs.ScanDescriptor) bool
	options iqkvs.ScanOptions
}

func scanRefusalRows() []scanRefusalRow {
	ordered := func(d iqkvs.ScanDescriptor) bool { return d.Ordered }
	snapshot := func(d iqkvs.ScanDescriptor) bool { return d.Snapshot }
	resumable := func(d iqkvs.ScanDescriptor) bool { return d.Resumable }
	return []scanRefusalRow{
		{"a reverse walk", ordered, iqkvs.ScanOptions{Limit: 10, Direction: iqkvs.Reverse}},
		{"a range from a start", ordered, iqkvs.ScanOptions{Limit: 10, Start: "key-05"}},
		{"a range up to an end", ordered, iqkvs.ScanOptions{Limit: 10, End: "key-15"}},
		{"a consistent walk", snapshot, iqkvs.ScanOptions{Limit: 10, Consistent: true}},
		// A cursor no store here produced, since none produces one; it stands
		// for a token carried over from some other store.
		{"a resumed walk", resumable, iqkvs.ScanOptions{Limit: 10, Cursor: "42"}},
	}
}

// scanDoor is one way into a store's enumeration.
//
// walk asks for the enumeration and takes it to its end. It returns how many
// entries came back, the error the enumeration reported, and whether that
// error came back when the enumeration was asked for rather than while it was
// walked, which only an iterator can do.
type scanDoor struct {
	name string
	walk func(ctx context.Context, st iqkvs.Store, o iqkvs.ScanOptions) (served int, err error, atCreation bool)
}

func scanDoors() []scanDoor {
	return []scanDoor{
		{"Scan", func(ctx context.Context, st iqkvs.Store, o iqkvs.ScanOptions) (int, error, bool) {
			sc, ok := iqkvs.FeaturesOf(st).Scanner()
			if !ok {
				return 0, errors.New("the store offers no Scan"), false
			}
			return walkSeq(sc.Scan(ctx, o))
		}},
		{"Keys", func(ctx context.Context, st iqkvs.Store, o iqkvs.ScanOptions) (int, error, bool) {
			sc, ok := iqkvs.FeaturesOf(st).Scanner()
			if !ok {
				return 0, errors.New("the store offers no Keys"), false
			}
			return walkSeq(sc.Keys(ctx, o))
		}},
		{"NewIterator", func(ctx context.Context, st iqkvs.Store, o iqkvs.ScanOptions) (int, error, bool) {
			is, ok := iqkvs.FeaturesOf(st).IteratorScanner()
			if !ok {
				return 0, errors.New("the store offers no NewIterator"), false
			}
			it, err := is.NewIterator(ctx, o)
			if err != nil {
				return 0, err, true
			}
			defer func() { _ = it.Close() }()
			served := 0
			for it.Next(ctx) {
				served++
			}
			return served, it.Err(), false
		}},
		{"a typed Scan", func(ctx context.Context, st iqkvs.Store, o iqkvs.ScanOptions) (int, error, bool) {
			return walkSeq(iqkvs.Typed(st, codec.Bytes()).Scan(ctx, o))
		}},
		{"a typed Keys", func(ctx context.Context, st iqkvs.Store, o iqkvs.ScanOptions) (int, error, bool) {
			return walkSeq(iqkvs.Typed(st, codec.Bytes()).Keys(ctx, o))
		}},
	}
}

// walkSeq takes a sequence to its end or to its first error.
func walkSeq[T any](seq iter.Seq2[T, error]) (int, error, bool) {
	served := 0
	for _, err := range seq {
		if err != nil {
			return served, err, false
		}
		served++
	}
	return served, nil, false
}

// Each field of the scan descriptor is a promise about an option: an ordered
// enumeration takes a direction and a range, one with a snapshot takes the
// consistency flag, and a resumable one takes a cursor. So the option is
// refused, as unsupported, exactly when the field does not claim it, and
// through every door onto the enumeration a caller can reach from a store this
// package builds: Scan, Keys, NewIterator, and the typed store's Scan and Keys
// over it. The generic stores in memory/generic have no enumeration that takes
// options, so there is nothing of theirs to ask.
//
// NewIterator is held to more than the others, because reporting a bad option
// when the iterator is created is what it offers over a sequence: a refusal has
// to be its error, and not an iterator whose Next returns false at once and
// whose Err says why. It used to be the second. The redis and file drivers
// refuse from NewIterator itself, so a caller who tested that error for
// ErrUnsupported to fall back to a full walk and a sort got the fallback from
// them and, from a memory store, an empty range it could not tell from one.
//
// No store here claims a resumable enumeration, and the cursor used to be
// ignored rather than refused: the walk began from the first key, so a caller
// resuming got the first page again, with no error, where the drivers that
// cannot resume refuse.
func TestTheScanDescriptorAgreesWithWhatEveryEnumerationRefuses(t *testing.T) {
	ctx := t.Context()
	for name, build := range scanRefusalStores(t) {
		t.Run(name, func(t *testing.T) {
			st := build()
			t.Cleanup(func() { _ = st.Close() })
			for i := range 20 {
				if err := st.Set(ctx, fmt.Sprintf("key-%02d", i), []byte("v")); err != nil {
					t.Fatalf("populating: %v", err)
				}
			}
			scan := st.Descriptor().Scan

			for _, row := range scanRefusalRows() {
				claimed := row.claimed(scan)
				for _, door := range scanDoors() {
					t.Run(row.name+"/"+door.name, func(t *testing.T) {
						served, err, atCreation := door.walk(ctx, st, row.options)
						switch {
						case claimed && err != nil:
							t.Errorf("the scan descriptor claims %s and it was refused: %v", row.name, err)
						case claimed && served == 0:
							t.Errorf("the scan descriptor claims %s and it served nothing from a store "+
								"holding entries it should have found", row.name)
						case !claimed && err == nil:
							t.Errorf("the scan descriptor does not claim %s and it was served, %d entries",
								row.name, served)
						case !claimed && !errors.Is(err, iqkvs.ErrUnsupported):
							t.Errorf("%s was refused with %v, want ErrUnsupported", row.name, err)
						case !claimed && served != 0:
							t.Errorf("%s was refused after %d entries had been served", row.name, served)
						case !claimed && door.name == "NewIterator" && !atCreation:
							t.Errorf("NewIterator returned an iterator for %s, which this store refuses, "+
								"and reported the refusal only from Err: %v", row.name, err)
						}
					})
				}
			}
		})
	}
}
