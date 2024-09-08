package goutil

import "reflect"

// Fields enumerates immutable type metadata.
func Fields(t reflect.Type) func(func(reflect.StructField) bool) {
	n := t.NumField()
	return func(yield func(reflect.StructField) bool) {
		for i := 0; i < n; i++ {
			if !yield(t.Field(i)) {
				return
			}
		}
	}
}
