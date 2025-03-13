package memory

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// refusingTable is a real table that refuses the writes it is told to refuse,
// and refuses them late: it asks the store's update what the write does, lets
// that decision stand, changes nothing, and only then reports the failure.
//
// That is a table meeting a limit of its own after the store's callback has
// decided, which is the one moment the store's count can have moved for a
// change that then did not happen. The one table here with a limit a test can
// reach, the bounded table under the reject policy, keeps its own bound, and
// the store stands its admission gate down in front of it; so the gate's
// handling of a late refusal is reachable only through a table built to have
// one. It fails writes that create nothing too, with an error that is not a
// capacity refusal, so that the store's handling of that is tested without
// damaging a real table to get it.
type refusingTable struct {
	engine.Engine
	refuse func(key string, action engine.Action) bool
	// batchErr, when it is set, is what every batch fails with, outright.
	batchErr error
	// between runs after a refused write's decision and before its refusal is
	// reported, when it is set.
	between func()
}

// errCeiling is a table's own limit, which a write that creates an entry meets:
// a capacity refusal the store's admission gate did not make. errTableFailed
// is any other failure of a table's.
var (
	errCeiling     = fmt.Errorf("%w: the table is at a limit of its own", iqkvs.ErrCapacity)
	errTableFailed = errors.New("the table failed the write")
)

func (r *refusingTable) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	var (
		refused  engine.Action
		creating bool
	)
	res, err := r.Engine.Update(h, key, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
		next, action, err := fn(cur, found, present)
		if err != nil || action == engine.ActionNone || !r.refuse(key, action) {
			return next, action, err
		}
		refused, creating = action, action == engine.ActionSet && !present
		return cur, engine.ActionNone, nil
	})
	if err != nil || refused == engine.ActionNone {
		return res, err
	}
	if r.between != nil {
		r.between()
	}
	if creating {
		return engine.Result{}, errCeiling
	}
	return engine.Result{}, errTableFailed
}

func (r *refusingTable) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	if r.batchErr != nil {
		return nil, r.batchErr
	}
	return r.Engine.UpdateMany(hs, keys, now, fn, atomicBatch)
}

func newRefusingStore(t *testing.T, maxEntries int64, refuse func(string, engine.Action) bool) (*store, *refusingTable) {
	t.Helper()
	table := &refusingTable{Engine: newTable(EngineStriped, Config{Shards: 4}.defaults(), nil), refuse: refuse}
	s := newStore(table, Config{Shards: 4, MaxEntries: maxEntries})
	t.Cleanup(func() { _ = s.Close() })
	return s, table
}

// requireOpError requires err to be the store's classified error for op, of
// kind, carrying cause: the table's own error, or the store's where the
// refusal is the store's.
func requireOpError(t *testing.T, err error, op iqkvs.Operation, kind iqkvs.ErrorKind, cause error) {
	t.Helper()
	var oe *iqkvs.OpError
	if !errors.As(err, &oe) {
		t.Fatalf("%v: the refusal reached the caller as %v, which is not an *iqkvs.OpError", op, err)
	}
	if oe.Operation != op || oe.Kind != kind {
		t.Errorf("the refusal was reported as %v of kind %v, want %v of kind %v", oe.Operation, oe.Kind, op, kind)
	}
	if !errors.Is(err, cause) {
		t.Errorf("%v: the refusal %v does not carry the error it was made for", op, err)
	}
}

// A write the table refuses after the store has claimed a place for it gives
// the place back, so a store bounded at one entry that has seen any number of
// such refusals still takes one entry, and then no more. Every single-key
// writer that can create an entry is here: Set, SetString, StoreString, SetTTL,
// Create, Swap, CompareAndSwap with the zero version, and Increment. Each
// reports the refusal as the store's capacity error for its own operation,
// carrying the table's, and leaves the key absent. The batch writers are not
// here, because refusingTable fails a batch outright rather than refusing one
// key of it late.
func TestARefusedCreationGivesItsPlaceBack(t *testing.T) {
	s, _ := newRefusingStore(t, 1, func(key string, action engine.Action) bool {
		return key == "refused" && action == engine.ActionSet
	})
	ctx := testutil.CleanupContext(t)

	cases := []struct {
		name  string
		op    iqkvs.Operation
		write func() error
	}{
		{"Set", iqkvs.OpSet, func() error { return s.Set(ctx, "refused", []byte("v")) }},
		{"SetString", iqkvs.OpSet, func() error { return s.SetString(ctx, "refused", "v") }},
		{"StoreString", iqkvs.OpSet, func() error { return s.StoreString("refused", "v") }},
		{"SetTTL", iqkvs.OpSet, func() error { return s.SetTTL(ctx, "refused", []byte("v"), time.Hour) }},
		{"Create", iqkvs.OpCreate, func() error {
			_, err := s.Create(ctx, "refused", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", iqkvs.OpSwap, func() error {
			_, _, err := s.Swap(ctx, "refused", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndSwap", iqkvs.OpCompareAndSwap, func() error {
			_, _, err := s.CompareAndSwap(ctx, "refused", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Increment", iqkvs.OpIncrement, func() error {
			_, err := s.Increment(ctx, "refused", 1, 0)
			return err
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			requireOpError(t, c.write(), c.op, iqkvs.KindCapacity, errCeiling)
			if _, ok := s.lookup("refused"); ok {
				t.Fatal("the refused key is in the store")
			}
		})
	}

	if err := s.Set(ctx, "a", []byte("v")); err != nil {
		t.Fatalf("a store bounded at one entry, holding none, refused its first key after %d "+
			"refusals by its table: %v", len(cases), err)
	}
	if err := s.Set(ctx, "b", []byte("v")); !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("a store bounded at one entry took a second key, returning %v", err)
	}
	if n := s.Stats().Entries; n != 1 {
		t.Errorf("the store holds %d entries under a bound of one", n)
	}
}

// A deletion the table refuses after the store has freed the entry's place
// takes the place back, because the entry is still there: a store bounded at
// one entry, still holding it, refuses a second key.
func TestARefusedDeletionKeepsItsPlace(t *testing.T) {
	s, _ := newRefusingStore(t, 1, func(key string, action engine.Action) bool {
		return key == "kept" && action == engine.ActionDelete
	})
	ctx := testutil.CleanupContext(t)

	if err := s.Set(ctx, "kept", []byte("v")); err != nil {
		t.Fatal(err)
	}
	err := s.Delete(ctx, "kept")
	requireOpError(t, err, iqkvs.OpDelete, iqkvs.KindInternal, errTableFailed)
	if _, ok := s.lookup("kept"); !ok {
		t.Fatal("the entry whose deletion the table refused is gone")
	}

	if err := s.Set(ctx, "another", []byte("v")); !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("a store bounded at one entry and still holding it took a second key, returning %v: "+
			"the refused deletion's place was given away", err)
	}
	if n := s.Stats().Entries; n != 1 {
		t.Errorf("the store holds %d entries under a bound of one", n)
	}
}

// A refusal that arrives after the store has been cleared moves nothing,
// because the clear has already stated what the store holds, and that
// statement did not include the place the refused write claimed.
func TestARefusalAfterAClearLeavesTheClearsCount(t *testing.T) {
	s, table := newRefusingStore(t, 2, func(key string, action engine.Action) bool {
		return key == "refused" && action == engine.ActionSet
	})
	ctx := testutil.CleanupContext(t)
	table.between = func() {
		if err := s.Clear(context.Background()); err != nil {
			t.Errorf("the clear between the decision and the refusal failed: %v", err)
		}
	}

	if err := s.Set(ctx, "cleared", []byte("v")); err != nil {
		t.Fatal(err)
	}
	err := s.Set(ctx, "refused", []byte("v"))
	requireOpError(t, err, iqkvs.OpSet, iqkvs.KindCapacity, errCeiling)
	if _, ok := s.lookup("cleared"); ok {
		t.Fatal("the clear left an entry behind, so this case is not about a count after a clear")
	}

	for i, key := range []string{"a", "b"} {
		if err := s.Set(ctx, key, []byte("v")); err != nil {
			t.Fatalf("a cleared store bounded at two entries refused key %d of two: %v", i+1, err)
		}
	}
	if err := s.Set(ctx, "c", []byte("v")); !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("a cleared store bounded at two entries took a third key, returning %v: the "+
			"refusal gave back a place the clear had already accounted for", err)
	}
}

// Every single-key and batch write of the store's that reaches an entry the
// table already holds reports the table's failure of it as the store's own
// error, naming the operation and classed as internal, and changes nothing.
// Create is not among them, because it writes only a key that is absent; a
// table refusing a creation is the capacity case
// TestARefusedCreationGivesItsPlaceBack holds, Create included.
// DeletePrefix is left out too: it hands the keys it finds to the batch delete,
// whose failure names OpDeleteMany, while its own check of the store names
// OpDelete, and which of the two its failure should name is not settled here.
//
// A table failing a write is rare and every path here passes it through the
// same classification, so the property is stated once over all of them: the
// design's error model has every failure other than a miss arrive as an
// *iqkvs.OpError, and a bare error from a table would reach a caller who
// matches on the kind as something it cannot classify. Increment also refuses
// on its own account, for a value that is not an integer or a sum that would
// overflow, and those refusals are the caller's; it used to class a failure of
// the table's with them, as invalid, which told the caller its own argument was
// at fault. Its counter has a key of its own, because "before" is refused as
// not an integer before the table has anything to fail.
func TestATableFailureReachesEveryWriterAsTheStoresError(t *testing.T) {
	s, table := newRefusingStore(t, 0, func(string, engine.Action) bool { return false })
	ctx := testutil.CleanupContext(t)

	// Written before the table starts refusing them, through the table itself.
	if err := s.Set(ctx, "k", []byte("before")); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "n", []byte("7")); err != nil {
		t.Fatal(err)
	}
	vv, ok, err := s.GetVersioned(ctx, "k")
	if err != nil || !ok {
		t.Fatalf("reading the key back: %v, found=%v", err, ok)
	}
	table.refuse = func(key string, _ engine.Action) bool { return key == "k" || key == "n" }

	// unchanged requires both entries to be as they were written.
	unchanged := func(t *testing.T) {
		t.Helper()
		for _, e := range []struct{ name, key, want string }{
			{"entry", "k", "before"},
			{"counter", "n", "7"},
		} {
			r, ok := s.lookup(e.key)
			if !ok || r.Val != e.want || r.Exp != 0 {
				t.Errorf("a write the table failed changed the %s: found=%v, expiry set=%v, value unchanged=%v",
					e.name, ok, r.Exp != 0, r.Val == e.want)
			}
		}
	}

	for _, c := range []struct {
		name  string
		op    iqkvs.Operation
		batch bool
		write func() error
	}{
		{"Set", iqkvs.OpSet, false, func() error { return s.Set(ctx, "k", []byte("after")) }},
		{"SetString", iqkvs.OpSet, false, func() error { return s.SetString(ctx, "k", "after") }},
		{"StoreString", iqkvs.OpSet, false, func() error { return s.StoreString("k", "after") }},
		{"SetTTL", iqkvs.OpSet, false, func() error { return s.SetTTL(ctx, "k", []byte("after"), time.Hour) }},
		{"Replace", iqkvs.OpReplace, false, func() error {
			_, err := s.Replace(ctx, "k", []byte("after"), iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", iqkvs.OpSwap, false, func() error {
			_, _, err := s.Swap(ctx, "k", []byte("after"), iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndSwap", iqkvs.OpCompareAndSwap, false, func() error {
			_, _, err := s.CompareAndSwap(ctx, "k", vv.Version, []byte("after"), iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndSwapValue", iqkvs.OpCompareAndSwap, false, func() error {
			_, err := s.CompareAndSwapValue(ctx, "k", []byte("before"), []byte("after"), iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndDelete", iqkvs.OpCompareAndDelete, false, func() error {
			_, err := s.CompareAndDelete(ctx, "k", vv.Version)
			return err
		}},
		{"Delete", iqkvs.OpDelete, false, func() error { return s.Delete(ctx, "k") }},
		{"Remove", iqkvs.OpDelete, false, func() error { return s.Remove("k") }},
		{"Touch", iqkvs.OpTouch, false, func() error {
			_, err := s.Touch(ctx, "k", time.Hour)
			return err
		}},
		{"Persist", iqkvs.OpPersist, false, func() error {
			_, err := s.Persist(ctx, "k")
			return err
		}},
		{"GetAndTouch", iqkvs.OpGetAndTouch, false, func() error {
			_, _, err := s.GetAndTouch(ctx, "k", time.Hour)
			return err
		}},
		{"Increment", iqkvs.OpIncrement, false, func() error {
			_, err := s.Increment(ctx, "n", 1, 0)
			return err
		}},
		{"SetMany", iqkvs.OpSetMany, true, func() error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("after")}})
		}},
		{"AtomicSetMany", iqkvs.OpSetMany, true, func() error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("after")}})
		}},
		{"DeleteMany", iqkvs.OpDeleteMany, true, func() error { return s.DeleteMany(ctx, []string{"k", "n"}) }},
		{"AtomicDeleteMany", iqkvs.OpDeleteMany, true, func() error { return s.AtomicDeleteMany(ctx, []string{"k", "n"}) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.batch {
				table.batchErr = errTableFailed
			}
			defer func() { table.batchErr = nil }()
			requireOpError(t, c.write(), c.op, iqkvs.KindInternal, errTableFailed)
			unchanged(t)
		})
	}
}

// Increment's own refusals, of a value that is not an integer and of a sum
// that would overflow, are the caller's and are classified as invalid, on a
// table that would have failed the write had the update asked it to make one.
// Neither changes the value.
func TestIncrementsOwnRefusalsAreTheCallers(t *testing.T) {
	s, table := newRefusingStore(t, 0, func(string, engine.Action) bool { return false })
	ctx := testutil.CleanupContext(t)
	for key, value := range map[string]string{"text": "not a number", "edge": strconv.FormatInt(math.MaxInt64, 10)} {
		if err := s.Set(ctx, key, []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	table.refuse = func(string, engine.Action) bool { return true }

	for _, c := range []struct {
		name, key, want string
		cause           error
	}{
		{"NotAnInteger", "text", "not a number", iqkvs.ErrNotAnInteger},
		{"Overflow", "edge", strconv.FormatInt(math.MaxInt64, 10), iqkvs.ErrOverflow},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := s.Increment(ctx, c.key, 1, 0)
			requireOpError(t, err, iqkvs.OpIncrement, iqkvs.KindInvalid, c.cause)
			if r, ok := s.lookup(c.key); !ok || r.Val != c.want {
				t.Errorf("a refused increment changed the value: found=%v, value unchanged=%v", ok, r.Val == c.want)
			}
		})
	}
}

// A table's failure of the batch that loads an image reaches the caller as the
// store's own error for the load, carrying the table's error and classed by
// it: as corrupt when the table reports damage, as invalid when it reports an
// invalid argument, as capacity when it reports a capacity refusal, and as
// internal when it reports anything else. The batch is the table's, not the
// reader's the caller supplied, so no failure of it is the caller's to be
// handed back as it came. Each time, the store keeps what it held and its count
// of it: bounded at two entries and holding one, it takes one more key after
// the failed load, and then no more.
func TestATableFailureOfALoadIsTheStoresError(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	src, _ := newRefusingStore(t, 0, func(string, engine.Action) bool { return false })
	if err := src.Set(ctx, "loaded", []byte("v")); err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if err := src.SaveImage(ctx, &image); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		name  string
		cause error
		kind  iqkvs.ErrorKind
	}{
		{"Other", errTableFailed, iqkvs.KindInternal},
		{"Damage", fmt.Errorf("%w: the table's own index is damaged", iqkvs.ErrCorrupt), iqkvs.KindCorrupt},
		{"InvalidArgument", fmt.Errorf("%w: the table cannot hold this", iqkvs.ErrInvalidArgument), iqkvs.KindInvalid},
		{"Capacity", errCeiling, iqkvs.KindCapacity},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, table := newRefusingStore(t, 2, func(string, engine.Action) bool { return false })
			if err := s.Set(ctx, "k", []byte("before")); err != nil {
				t.Fatal(err)
			}
			table.batchErr = c.cause
			err := s.LoadImage(ctx, bytes.NewReader(image.Bytes()))
			table.batchErr = nil
			requireOpError(t, err, iqkvs.OpLoadImage, c.kind, c.cause)

			if r, ok := s.lookup("k"); !ok || r.Val != "before" {
				t.Errorf("a load the table failed changed what the store held: found=%v, value unchanged=%v", ok, r.Val == "before")
			}
			if _, ok := s.lookup("loaded"); ok {
				t.Error("a load the table failed put the image's entry in the store")
			}
			if err := s.Set(ctx, "after", []byte("v")); err != nil {
				t.Fatalf("a store bounded at two entries and holding one refused a second after a load "+
					"the table failed: %v", err)
			}
			if err := s.Set(ctx, "third", []byte("v")); !errors.Is(err, iqkvs.ErrCapacity) {
				t.Errorf("a store bounded at two entries took a third after a load the table failed, returning %v", err)
			}
		})
	}
}
