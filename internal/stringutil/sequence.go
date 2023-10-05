// Package stringutil supplies callback splitting.
package stringutil

import "strings"

func SplitSeq(s, sep string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for _, v := range strings.Split(s, sep) {
			if !yield(v) {
				return
			}
		}
	}
}
func SplitAfterSeq(s, sep string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for _, v := range strings.SplitAfter(s, sep) {
			if !yield(v) {
				return
			}
		}
	}
}
func FieldsSeq(s string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for _, v := range strings.Fields(s) {
			if !yield(v) {
				return
			}
		}
	}
}
func FieldsFuncSeq(s string, f func(rune) bool) func(func(string) bool) {
	return func(yield func(string) bool) {
		for _, v := range strings.FieldsFunc(s, f) {
			if !yield(v) {
				return
			}
		}
	}
}
