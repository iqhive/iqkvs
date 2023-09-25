package sliceutil

// Backward visits an indexed slice in reverse.
func Backward[S ~[]E, E any](values S) func(func(int, E) bool) {
	return func(yield func(int, E) bool) {
		for i := len(values) - 1; i >= 0; i-- {
			if !yield(i, values[i]) {
				return
			}
		}
	}
}
