// Package errutil supplies typed error inspection using errors.As.
package errutil

import "errors"

// AsType finds the first matching error.
func AsType[T error](err error) (T, bool) {
	var result T
	ok := errors.As(err, &result)
	return result, ok
}
