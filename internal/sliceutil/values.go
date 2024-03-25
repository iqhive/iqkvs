package sliceutil

// Values visits slice elements through callbacks.
func Values[S ~[]E, E any](values S) func(func(E) bool) {
	return func(yield func(E) bool) {
		for _, value := range values {
			if !yield(value) {
				return
			}
		}
	}
}
