package memory_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory"
)

// The context-free forms answer a closed store as closed wherever they can
// say so. LoadString and AppendValue have no error to return, so they find
// nothing, where GetString and Append refuse the read as closed; ViewValue and
// Remove are refused as closed, as View and Delete are.
//
// The borrow's refusal is the store's own error naming the read, because View
// refuses a closed store with one and ViewValue is the same read without a
// context; a bare sentinel from one and a classified error from the other
// would leave a caller who matches on the kind handling a closed store twice.
func TestTheContextFreeFormsAnswerAClosedStore(t *testing.T) {
	s := memory.NewReadMostly(memory.Config{})
	if err := s.Set(testutil.CleanupContext(t), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	if v, ok := s.LoadString("k"); ok || v != "" {
		t.Errorf("LoadString on a closed store returned a value of %d bytes, found=%v", len(v), ok)
	}

	dst := []byte("prefix")
	got, ok := s.AppendValue("k", dst)
	if ok || string(got) != "prefix" {
		t.Errorf("AppendValue on a closed store returned found=%v and changed its destination: %v",
			ok, string(got) != "prefix")
	}

	called := false
	ok, err := s.ViewValue("k", func([]byte) error { called = true; return nil })
	if ok || called {
		t.Errorf("ViewValue on a closed store reported found=%v and called its function=%v", ok, called)
	}
	var oe *iqkvs.OpError
	if !errors.As(err, &oe) || oe.Kind != iqkvs.KindClosed || oe.Operation != iqkvs.OpGet {
		t.Errorf("ViewValue on a closed store returned %v, want the store's closed error for a read", err)
	}
	if !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("ViewValue's refusal %v does not match ErrClosed", err)
	}

	if err := s.Remove("k"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Remove on a closed store returned %v, want ErrClosed", err)
	}
}

// Remove is Delete without a context, and removes exactly what it names.
func TestRemoveDeletesTheKeyItNames(t *testing.T) {
	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })
	ctx := testutil.CleanupContext(t)
	for _, k := range []string{"gone", "kept"} {
		if err := s.Set(ctx, k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	if err := s.Remove("gone"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.Get(ctx, "gone"); ok {
		t.Error("Remove left the key it named")
	}
	if _, ok, _ := s.Get(ctx, "kept"); !ok {
		t.Error("Remove took a key it did not name")
	}
	if err := s.Remove("never written"); err != nil {
		t.Errorf("removing a key that is not there returned %v, and a miss is not an error", err)
	}
	if st := s.Stats(); st.Deletes != 1 {
		t.Errorf("the store counted %d deletes for one removal of a present key and one of an absent one", st.Deletes)
	}
}

// A Snapshot that holds no view, whether a nil pointer or the zero value, is
// safe to read and holds nothing.
func TestASnapshotWithNoViewHoldsNothing(t *testing.T) {
	for name, sn := range map[string]*memory.Snapshot{"nil": nil, "zero": {}} {
		t.Run(name, func(t *testing.T) {
			if v, ok := sn.Get("k"); ok || v != nil {
				t.Errorf("Get found=%v", ok)
			}
			if v, ok := sn.LoadString("k"); ok || v != "" {
				t.Errorf("LoadString found=%v", ok)
			}
			if n := sn.Len(); n != 0 {
				t.Errorf("it holds %d entries", n)
			}
			sn.Range(func(string, string) bool {
				t.Error("a walk of it visited an entry")
				return true
			})
		})
	}
}
