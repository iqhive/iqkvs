package apilab

import (
	"errors"
	"fmt"
)

// criterion 17: how a miss is reported.
//
// (a) a found flag beside the value; (b) a sentinel error; (c) a distinct
// method. The measurable question is what a miss costs, because a miss is the
// most common outcome in any cache that is not warm, and a shape that
// allocates on one turns a cold start into a garbage-collection event.

// ErrMissSentinel is the sentinel the error-returning prototype uses.
var ErrMissSentinel = errors.New("apilab: not found")

// MissFlag reports a miss with a boolean beside the value.
func (f *Fixture) MissFlag(key string) ([]byte, bool) { return f.load(key) }

// MissSentinel reports a miss by returning a package-level sentinel.
//
// The sentinel itself costs nothing: it is created once. What costs is what
// callers then do, which the benchmark measures.
func (f *Fixture) MissSentinel(key string) ([]byte, error) {
	v, ok := f.load(key)
	if !ok {
		return nil, ErrMissSentinel
	}
	return v, nil
}

// MissWrapped reports a miss by returning an error carrying the key, which is
// what a driver would naturally write if the shape invited it.
//
// It is here to be rejected. It is the version that reads best in isolation
// and is worst in aggregate: the message is helpful, and building it on every
// miss allocates on the most common path in the library.
func (f *Fixture) MissWrapped(key string) ([]byte, error) {
	v, ok := f.load(key)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrMissSentinel, key)
	}
	return v, nil
}
