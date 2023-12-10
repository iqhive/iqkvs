// Package sliceutil supplies sorted callback iteration.
package sliceutil

import (
	"cmp"
	"slices"
)

func Sorted[E cmp.Ordered](seq func(func(E) bool)) []E {
	var values []E
	seq(func(value E) bool { values = append(values, value); return true })
	slices.Sort(values)
	return values
}
