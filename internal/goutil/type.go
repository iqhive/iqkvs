package goutil

import "reflect"

// TypeFor obtains a generic type without relying on a zero value's dynamic type.
func TypeFor[T any]() reflect.Type { return reflect.TypeOf((*T)(nil)).Elem() }
