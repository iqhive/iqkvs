package swiss

import "testing"

// A table built with no size hint has no groups until its first insertion,
// and measuring it then reports an empty table rather than dividing by the
// groups it does not have.
func TestAnEmptyTableMeasuresAsEmpty(t *testing.T) {
	m := New[int](0).Metrics()
	if m != (Metrics{}) {
		t.Errorf("a table with no groups measures as %+v, want every figure zero", m)
	}
}
