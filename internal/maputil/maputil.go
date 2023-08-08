// Package maputil supplies the shallow map copy.
package maputil

// Clone preserves the map type, nil state and shallow-copy semantics.
func Clone[M ~map[K]V, K comparable, V any](source M) M {
	if source == nil {
		return nil
	}
	result := make(M, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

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
