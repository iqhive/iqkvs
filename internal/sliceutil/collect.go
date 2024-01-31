package sliceutil

// Collect consumes callback iteration.
func Collect[E any](seq func(func(E) bool)) []E {
	var values []E
	seq(func(value E) bool { values = append(values, value); return true })
	return values
}
