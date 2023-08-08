// Package sliceutil supplies the string-slice operations needed on Go 1.20.
package sliceutil

import "sort"

func Equal[E comparable](a, b []E) bool {
	if len(a) != len(b) {
		return false
	}
	for i, v := range a {
		if v != b[i] {
			return false
		}
	}
	return true
}
func Contains[E comparable](values []E, wanted E) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
func Sort[E ~string](values []E) {
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
}
func IsSorted[E ~string](values []E) bool {
	return sort.SliceIsSorted(values, func(i, j int) bool { return values[i] < values[j] })
}
func Reverse[E any](values []E) {
	for i, j := 0, len(values)-1; i < j; i, j = i+1, j-1 {
		values[i], values[j] = values[j], values[i]
	}
}
func Sorted[E ~string](seq func(func(E) bool)) []E {
	var values []E
	seq(func(value E) bool { values = append(values, value); return true })
	Sort(values)
	return values
}
