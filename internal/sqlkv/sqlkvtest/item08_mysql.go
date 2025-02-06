package sqlkvtest

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item08MySQL is item 8: a MySQL or MariaDB pool borrowed through New with
// clientFoundRows=true, which makes an UPDATE report the rows it matched
// rather than the rows it changed: conformance and the suite still pass,
// because the core reads rows affected only as zero or more than zero.
//
// The engine module runs conformance and this suite over such a pool as
// subjects of their own. This item is the differential beside them: one
// script of every write whose answer comes from a rows-affected count, over
// the states where a matched count and a changed count differ (a write that
// leaves a row as it was, a key written again to the same deadline, a lapsed
// row, an absent key), run on the subject's store and on a found-rows store
// (Hooks.FoundRows), on two clocks moved together. Every answer must be the
// same on both, and so must the rows they leave.
func item08MySQL(t *testing.T, s Subject) {
	if s.Engine != sqlkv.EngineMySQL {
		t.Skip("item 8: MySQL and MariaDB's clientFoundRows")
	}
	if s.Hooks.FoundRows == nil {
		t.Skip("item 8: the subject supplies no FoundRows hook")
	}
	plain, plainClock := s.open(t)
	foundClock := s.NewClock()
	found := s.Hooks.FoundRows(t, foundClock)
	for _, st := range []iqkvs.Store{plain, found} {
		if _, ok := iqkvs.FeaturesOf(st).ConditionalWriter(); !ok {
			t.Fatal("item 8: a MySQL store without conditional writes")
		}
	}
	for i, step := range foundRowsScript() {
		if step.advance > 0 {
			plainClock.Advance(step.advance)
			foundClock.Advance(step.advance)
			continue
		}
		a, aerr := step.run(t, plain)
		b, berr := step.run(t, found)
		if aerr != nil || berr != nil || a != b {
			t.Errorf("item 8: step %d, %s: %q, %v on the plain pool and %q, %v on the found-rows pool", i, step.name, a, aerr, b, berr)
		}
	}
	if s.Raw != nil {
		if a, b := tableSummary(t, s, plain), tableSummary(t, s, found); a != b {
			t.Errorf("item 8: the two stores' tables differ after the script:\nplain: %s\nfound: %s", a, b)
		}
	}
	CheckInvariants(t, s, found)
}

// tableSummary is a store's table as two stores that ran one script on
// clocks moved together must share it: each row's key, value, write counter
// and whether it has a deadline, in key order. Lives are random.
func tableSummary(t *testing.T, s Subject, st iqkvs.Store) string {
	t.Helper()
	raw := s.Raw(t, st)
	rows, err := raw.Rows(testutil.CleanupContext(t))
	_ = raw.Close()
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&b, "%q=%q ver %d deadline %v; ", r.Key, r.Value, r.Ver, r.Exp != nil)
	}
	return b.String()
}

// foundRowsStep is one write of item 8's script, or a move of both clocks.
type foundRowsStep struct {
	name    string
	advance time.Duration
	run     func(t *testing.T, st iqkvs.Store) (string, error)
}

// foundRowsScript is item 8's script.
func foundRowsScript() []foundRowsStep {
	var steps []foundRowsStep
	step := func(name string, run func(t *testing.T, f iqkvs.FeatureSet, st iqkvs.Store) (string, error)) {
		steps = append(steps, foundRowsStep{name: name, run: func(t *testing.T, st iqkvs.Store) (string, error) {
			return run(t, iqkvs.FeaturesOf(st), st)
		}})
	}
	say := fmt.Sprint
	const ttl = time.Second
	keep := iqkvs.WriteOptions{PreserveTTL: true}
	none := iqkvs.WriteOptions{}

	step("Set a new key", func(t *testing.T, _ iqkvs.FeatureSet, st iqkvs.Store) (string, error) {
		return "", st.Set(testutil.CleanupContext(t), "a", []byte("1"))
	})
	step("Set the value it holds", func(t *testing.T, _ iqkvs.FeatureSet, st iqkvs.Store) (string, error) {
		return "", st.Set(testutil.CleanupContext(t), "a", []byte("1"))
	})
	step("Delete an absent key", func(t *testing.T, _ iqkvs.FeatureSet, st iqkvs.Store) (string, error) {
		return "", st.Delete(testutil.CleanupContext(t), "absent")
	})
	step("Create over a live key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		cw, _ := f.ConditionalWriter()
		ok, err := cw.Create(testutil.CleanupContext(t), "a", []byte("2"), none)
		return say(ok), err
	})
	step("Create an absent key with a deadline", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		cw, _ := f.ConditionalWriter()
		ok, err := cw.Create(testutil.CleanupContext(t), "b", []byte("1"), iqkvs.WriteOptions{TTL: ttl})
		return say(ok), err
	})
	step("Replace with the value it holds", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		cw, _ := f.ConditionalWriter()
		ok, err := cw.Replace(testutil.CleanupContext(t), "a", []byte("1"), none)
		return say(ok), err
	})
	step("Replace an absent key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		cw, _ := f.ConditionalWriter()
		ok, err := cw.Replace(testutil.CleanupContext(t), "absent", []byte("1"), none)
		return say(ok), err
	})
	step("Replace with the value and deadline it holds", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		cw, _ := f.ConditionalWriter()
		ok, err := cw.Replace(testutil.CleanupContext(t), "b", []byte("1"), keep)
		return say(ok), err
	})
	step("Touch to the deadline it holds", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		tc, ok := f.Toucher()
		if !ok {
			return "no Touch", nil
		}
		found, err := tc.Touch(testutil.CleanupContext(t), "b", ttl)
		return say(found), err
	})
	step("Touch again, to the same deadline", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		tc, ok := f.Toucher()
		if !ok {
			return "no Touch", nil
		}
		found, err := tc.Touch(testutil.CleanupContext(t), "b", ttl)
		return say(found), err
	})
	step("Touch an absent key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		tc, ok := f.Toucher()
		if !ok {
			return "no Touch", nil
		}
		found, err := tc.Touch(testutil.CleanupContext(t), "absent", ttl)
		return say(found), err
	})
	step("Persist a key with no deadline", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		pe, ok := f.Persister()
		if !ok {
			return "no Persist", nil
		}
		found, err := pe.Persist(testutil.CleanupContext(t), "a")
		return say(found), err
	})
	step("GetAndTouch to the deadline it holds", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		gt, ok := f.GetToucher()
		if !ok {
			return "no GetAndTouch", nil
		}
		v, found, err := gt.GetAndTouch(testutil.CleanupContext(t), "b", ttl)
		return say(string(v), found), err
	})
	step("CompareAndSwapValue to the value it holds", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		vc, ok := f.ValueCompareAndSwapper()
		if !ok {
			return "no CompareAndSwapValue", nil
		}
		swapped, err := vc.CompareAndSwapValue(testutil.CleanupContext(t), "a", []byte("1"), []byte("1"), none)
		return say(swapped), err
	})
	step("CompareAndSwapValue expecting another value", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		vc, ok := f.ValueCompareAndSwapper()
		if !ok {
			return "no CompareAndSwapValue", nil
		}
		swapped, err := vc.CompareAndSwapValue(testutil.CleanupContext(t), "a", []byte("9"), []byte("1"), none)
		return say(swapped), err
	})
	step("CompareAndSwap to the value it holds, then with the same version", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		cas, ok := f.CompareAndSwapper()
		vr, ok2 := f.VersionedReader()
		if !ok || !ok2 {
			return "no CompareAndSwap", nil
		}
		vv, _, err := vr.GetVersioned(testutil.CleanupContext(t), "a")
		if err != nil {
			return "", err
		}
		first, _, err := cas.CompareAndSwap(testutil.CleanupContext(t), "a", vv.Version, []byte("1"), none)
		if err != nil {
			return "", err
		}
		again, _, err := cas.CompareAndSwap(testutil.CleanupContext(t), "a", vv.Version, []byte("1"), none)
		return say(first, again), err
	})
	step("CompareAndDelete with a version a write moved on", func(t *testing.T, f iqkvs.FeatureSet, st iqkvs.Store) (string, error) {
		cas, ok := f.CompareAndSwapper()
		vr, ok2 := f.VersionedReader()
		if !ok || !ok2 {
			return "no CompareAndDelete", nil
		}
		vv, _, err := vr.GetVersioned(testutil.CleanupContext(t), "a")
		if err != nil {
			return "", err
		}
		if err := st.Set(testutil.CleanupContext(t), "a", []byte("1")); err != nil {
			return "", err
		}
		deleted, err := cas.CompareAndDelete(testutil.CleanupContext(t), "a", vv.Version)
		return say(deleted), err
	})
	step("Increment an absent key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		co, ok := f.Counter()
		if !ok {
			return "no Increment", nil
		}
		n, err := co.Increment(testutil.CleanupContext(t), "n", 1, 0)
		return say(n), err
	})
	step("Increment by zero", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		co, ok := f.Counter()
		if !ok {
			return "no Increment", nil
		}
		n, err := co.Increment(testutil.CleanupContext(t), "n", 0, 0)
		return say(n), err
	})
	step("Swap in the value it holds", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		sw, ok := f.Swapper()
		if !ok {
			return "no Swap", nil
		}
		prev, found, err := sw.Swap(testutil.CleanupContext(t), "a", []byte("1"), none)
		return say(string(prev), found), err
	})
	step("SetTTL keys to lapse", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		tw, ok := f.TTLWriter()
		if !ok {
			return "no SetTTL", nil
		}
		for _, k := range []string{"c", "m", "p", "q", "r", "s"} {
			if err := tw.SetTTL(testutil.CleanupContext(t), k, []byte("5"), ttl); err != nil {
				return "", err
			}
		}
		return "", nil
	})
	steps = append(steps, foundRowsStep{name: "both clocks past every deadline", advance: 2 * ttl})
	step("Create over a lapsed key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		cw, _ := f.ConditionalWriter()
		ok, err := cw.Create(testutil.CleanupContext(t), "c", []byte("1"), none)
		return say(ok), err
	})
	step("Replace a lapsed key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		cw, _ := f.ConditionalWriter()
		ok, err := cw.Replace(testutil.CleanupContext(t), "b", []byte("1"), keep)
		return say(ok), err
	})
	step("Touch a lapsed key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		tc, ok := f.Toucher()
		if !ok {
			return "no Touch", nil
		}
		found, err := tc.Touch(testutil.CleanupContext(t), "p", ttl)
		return say(found), err
	})
	step("Persist a lapsed key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		pe, ok := f.Persister()
		if !ok {
			return "no Persist", nil
		}
		found, err := pe.Persist(testutil.CleanupContext(t), "q")
		return say(found), err
	})
	step("CompareAndSwapValue over a lapsed key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		vc, ok := f.ValueCompareAndSwapper()
		if !ok {
			return "no CompareAndSwapValue", nil
		}
		swapped, err := vc.CompareAndSwapValue(testutil.CleanupContext(t), "r", []byte("5"), []byte("5"), none)
		return say(swapped), err
	})
	step("Increment a lapsed counter", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		co, ok := f.Counter()
		if !ok {
			return "no Increment", nil
		}
		n, err := co.Increment(testutil.CleanupContext(t), "m", 1, 0)
		return say(n), err
	})
	step("Swap over a lapsed key", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		sw, ok := f.Swapper()
		if !ok {
			return "no Swap", nil
		}
		prev, found, err := sw.Swap(testutil.CleanupContext(t), "s", []byte("5"), none)
		return say(string(prev), found), err
	})
	step("the batches over kept, absent and lapsed keys", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		var out []string
		if bw, ok := f.BatchWriter(); ok {
			if err := bw.SetMany(testutil.CleanupContext(t), []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "d", Value: []byte("2")}}); err != nil {
				return "", err
			}
			if err := bw.DeleteMany(testutil.CleanupContext(t), []string{"d", "absent", "p"}); err != nil {
				return "", err
			}
			out = append(out, "batch")
		}
		if ab, ok := f.AtomicBatcher(); ok {
			if err := ab.AtomicSetMany(testutil.CleanupContext(t), []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "e", Value: []byte("1"), TTL: ttl}}); err != nil {
				return "", err
			}
			if err := ab.AtomicDeleteMany(testutil.CleanupContext(t), []string{"e", "absent", "q"}); err != nil {
				return "", err
			}
			out = append(out, "atomic")
		}
		return strings.Join(out, " "), nil
	})
	step("a Txn over kept, absent and lapsed keys", func(t *testing.T, f iqkvs.FeatureSet, _ iqkvs.Store) (string, error) {
		tx, ok := f.Transactor()
		if !ok {
			return "no Txn", nil
		}
		var read string
		err := tx.Txn(testutil.CleanupContext(t), func(tx iqkvs.Tx) error {
			v, found, err := tx.Get("a")
			if err != nil {
				return err
			}
			_, lapsed, err := tx.Get("r")
			if err != nil {
				return err
			}
			read = say(string(v), found, lapsed)
			if err := tx.Set("a", []byte("1"), none); err != nil {
				return err
			}
			if err := tx.Set("r", []byte("6"), keep); err != nil {
				return err
			}
			return tx.Delete("absent")
		})
		return read, err
	})
	step("Get every key", func(t *testing.T, _ iqkvs.FeatureSet, st iqkvs.Store) (string, error) {
		var b strings.Builder
		for _, k := range []string{"a", "b", "c", "d", "e", "m", "n", "p", "q", "r", "s", "absent"} {
			v, found, err := st.Get(testutil.CleanupContext(t), k)
			if err != nil {
				return "", err
			}
			fmt.Fprintf(&b, "%s=%q/%v ", k, v, found)
		}
		return b.String(), nil
	})
	return steps
}
