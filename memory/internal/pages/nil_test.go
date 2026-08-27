package pages_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// A nil vector is an empty one to every reader: it has no pages, holds no
// entry, refuses to replace one, and a walk of it visits nothing.
func TestANilVectorIsEmpty(t *testing.T) {
	var v *pages.Vector
	if n := v.Pages(); n != 0 {
		t.Errorf("a nil vector has %d pages", n)
	}
	if _, ok := v.Get(1); ok {
		t.Error("a nil vector returned an entry")
	}
	if next, err := v.With(1, pages.Entry{Ver: 1}); next != nil || !errors.Is(err, pages.ErrID) {
		t.Errorf("replacing an entry of a nil vector returned a vector=%v and %v, want ErrID", next != nil, err)
	}
	v.Range(func(pages.ID, pages.Entry) bool {
		t.Error("a walk of a nil vector visited an entry")
		return true
	})
}
