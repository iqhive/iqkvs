// Package maputil supplies callback map iteration.
package maputil

// Keys enumerates keys through a callback.
func Keys[M ~map[K]V, K comparable, V any](values M) func(func(K) bool) {
	return func(yield func(K) bool) {
		for key := range values {
			if !yield(key) {
				return
			}
		}
	}
}
