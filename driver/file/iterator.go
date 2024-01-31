package file

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
)

// NewIterator returns a pull-style enumeration.
//
// It is the same walk as Scan, driven by the caller rather than driving them.
// The difference that matters is that an invalid option is reported here, when
// the iterator is created, rather than as the first element of a sequence.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}

	next, stop := sequtil.Pull2(s.Scan(ctx, o))
	return &iterator{next: next, stop: stop}, nil
}

// iterator adapts the sequence to the pull interface.
//
// It holds the goroutine sequtil.Pull2 starts, which is why Close is not optional:
// an iterator abandoned without closing leaks it until the sequence is
// exhausted, and a bounded scan the caller stopped early never is.
type iterator struct {
	next func() (iqkvs.ScanEntry, error, bool)
	stop func()

	entry  iqkvs.ScanEntry
	err    error
	closed bool
}

// Next advances to the next entry.
func (it *iterator) Next(context.Context) bool {
	if it.closed || it.err != nil {
		return false
	}
	entry, err, ok := it.next()
	if !ok {
		return false
	}
	if err != nil {
		it.err = err
		return false
	}
	it.entry = entry
	return true
}

// Key returns the current key.
func (it *iterator) Key() string { return it.entry.Key }

// Value returns the current value, which belongs to the caller.
func (it *iterator) Value() []byte { return it.entry.Value }

// Version returns the current entry's version.
func (it *iterator) Version() iqkvs.Version { return it.entry.Version }

// Err returns the error that stopped the enumeration, if any.
func (it *iterator) Err() error { return it.err }

// Close releases the enumeration. It is safe to call more than once.
func (it *iterator) Close() error {
	if !it.closed {
		it.closed = true
		it.stop()
	}
	return nil
}
