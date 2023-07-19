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
