// Package sliceutil supplies sorted callback iteration.
package sliceutil

import "slices"

func Sorted[E ~string](seq func(func(E) bool)) []E {
	var values []E
	seq(func(value E) bool { values = append(values, value); return true })
	slices.Sort(values)
	return values
}
