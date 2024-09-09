package apilab

import (
	"iter"
	"sort"
)

// criterion 20: the shape of an enumeration.
//
// (a) a range-over-function sequence; (b) an explicit iterator with Next, Err
// and Close; (c) a callback. The measurable question is the per-entry cost,
// since an enumeration of a large keyspace pays it a great many times.

// ScanSeq yields entries as a sequence, so that a caller writes a range loop.
//
// The error travels beside each element, which is the only way a sequence can
// report one, and it means a caller who ignores it gets a silent truncation.
func (f *Fixture) ScanSeq(limit int) iter.Seq2[string, []byte] {
	return func(yield func(string, []byte) bool) {
		n := 0
		for _, key := range f.sortedKeys() {
			if n >= limit {
				return
			}
			v, ok := f.load(key)
			if !ok {
				continue
			}
			if !yield(key, clone(v)) {
				return
			}
			n++
		}
	}
}

// ScanIterator returns an explicit iterator.
//
// It can report an error before the first element and it can be closed, which
// a sequence cannot. It costs an allocation for the iterator itself and a
// method call per element.
type ScanIterator struct {
	keys  []string
	f     *Fixture
	limit int

	i     int
	key   string
	value []byte
}

// NewScanIterator returns an iterator over at most limit entries.
func (f *Fixture) NewScanIterator(limit int) *ScanIterator {
	return &ScanIterator{keys: f.sortedKeys(), f: f, limit: limit}
}

// Next advances to the next entry.
func (it *ScanIterator) Next() bool {
	for it.i < len(it.keys) && it.i < it.limit {
		key := it.keys[it.i]
		it.i++
		if v, ok := it.f.load(key); ok {
			it.key, it.value = key, clone(v)
			return true
		}
	}
	return false
}

// Key returns the current key.
func (it *ScanIterator) Key() string { return it.key }

// Value returns the current value.
func (it *ScanIterator) Value() []byte { return it.value }

// Close releases the iterator.
func (it *ScanIterator) Close() error { return nil }

// ScanCallback hands each entry to a function, stopping when it returns false.
func (f *Fixture) ScanCallback(limit int, fn func(key string, value []byte) bool) {
	n := 0
	for _, key := range f.sortedKeys() {
		if n >= limit {
			return
		}
		v, ok := f.load(key)
		if !ok {
			continue
		}
		if !fn(key, clone(v)) {
			return
		}
		n++
	}
}

// sortedKeys returns the keys in order, so that every prototype enumerates the
// same entries in the same order and the comparison is between the shapes.
func (f *Fixture) sortedKeys() []string {
	f.mu.RLock()
	keys := make([]string, 0, len(f.m))
	for k := range f.m {
		keys = append(keys, k)
	}
	f.mu.RUnlock()
	sort.Strings(keys)
	return keys
}
