package iqkvs

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs/internal/sequtil"
)

// ScanEntry is one entry of an enumeration.
//
// It is [TypedEntry] over bytes, so that a typed store of bytes, whose Scan
// yields typed entries, is a [Scanner] rather than a lookalike of one.
type ScanEntry = TypedEntry[[]byte]

// TypedEntry is one entry of an enumeration, for values of type T.
//
// Over bytes it is [ScanEntry], what every store's Scan yields; a [TypedStore]
// yields it over its own value type, with the value decoded.
type TypedEntry[T any] struct {
	// Key is the entry's key.
	Key string
	// Value is the entry's value when [ScanOptions.Values] was set, and the
	// zero value otherwise. It belongs to the caller and stays valid
	// indefinitely: a driver never hands out a buffer whose lifetime is tied to
	// an iterator or a transaction, because such a buffer turns an
	// ordinary-looking read into a use-after-free.
	Value T
	// Version identifies this state of the key, when the store has versions.
	Version Version
	// ExpiresAt is when the entry expires, when the store reports it.
	ExpiresAt time.Time
}

// SeqIter adapts an [Iterator] to a sequence, so that a store implementing one
// iteration style offers both.
//
// The iterator is closed when iteration ends, including when the consumer
// breaks out early, which is the case that leaks resources when it is
// forgotten.
func SeqIter(ctx context.Context, it Iterator) PairVisitor[ScanEntry, error] {
	return func(yield func(ScanEntry, error) bool) {
		defer it.Close() //nolint:errcheck // the iteration's own error is more informative
		for it.Next(ctx) {
			entry := ScanEntry{
				Key:     it.Key(),
				Value:   it.Value(),
				Version: it.Version(),
			}
			if !yield(entry, nil) {
				return
			}
		}
		if err := it.Err(); err != nil {
			yield(ScanEntry{}, err)
		}
	}
}

// IterSeq adapts a sequence to an [Iterator].
//
// It pulls from the sequence, so the iterator must be closed even if the
// enumeration is not run to completion; otherwise the goroutine driving the
// sequence is left parked forever.
func IterSeq(seq PairVisitor[ScanEntry, error]) Iterator {
	next, stop := sequtil.Pull2(seq)
	return &seqIterator{next: next, stop: stop}
}

// scanOffered reports whether a descriptor offers the walk o asks for: an
// ordered scan for a range or a reverse walk, [CapConsistentScan] for a
// consistent walk, and a resumable enumeration for a cursor.
//
// [MapKeys] always builds its iterator from its own sequence with [IterSeq],
// and [DefaultTTL] does over a store with only a sequence; each asks it before
// building one. A sequence can refuse only once it is pulled, so where the
// store underneath refuses such a walk from its sequence, the refusal would
// otherwise reach the caller from the iterator's Err after Next has returned
// false, and a caller who tests the error NewIterator returned for
// [ErrUnsupported] would take the empty iterator for an empty answer.
func scanOffered(d Descriptor, o ScanOptions) bool {
	ordered := d.Capabilities.Has(CapOrderedScan) && d.Scan.Ordered
	switch {
	case !ordered && (o.Start != "" || o.End != "" || o.Direction == Reverse):
		return false
	case o.Consistent && !d.Capabilities.Has(CapConsistentScan):
		return false
	case o.Cursor != "" && !d.Scan.Resumable:
		return false
	}
	return true
}

// refusedScan returns the error a wrapper owes a caller whose walk it answers
// itself rather than passing to the store underneath: invalid, when
// [ScanOptions.Validate] refused the options, and otherwise unsupported,
// because the wrapper's descriptor does not offer the walk. closed is the
// wrapper's own record that it has been closed.
//
// The store underneath, had it been asked, might have said something else
// first. The memory engines at their default report a nil context, then a
// closed store, then a cancelled context, before they validate options or
// judge a walk, and a wrapper answering in their place that said unsupported
// instead would tell a closed store's caller to change the request when what
// has to change is when it is made. So those three come first here too, in
// that order. A store underneath that was closed other than through the
// wrapper is not seen: only the wrapper's Close sets closed.
func refusedScan(ctx context.Context, closed bool, driver string, invalid error) error {
	switch {
	case ctx == nil:
		return &OpError{
			Operation: OpScan, Driver: driver, Kind: KindInvalid,
			Retry: RetryNever, Err: ErrInvalidArgument,
		}
	case closed:
		return &OpError{
			Operation: OpScan, Driver: driver, Kind: KindClosed,
			Retry: RetryNever, Err: ErrClosed,
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if invalid != nil {
		return invalid
	}
	return &OpError{
		Operation: OpScan, Driver: driver, Kind: KindUnsupported,
		Retry: RetryNever, Err: ErrUnsupported,
	}
}

type seqIterator struct {
	next   func() (ScanEntry, error, bool)
	stop   func()
	cur    ScanEntry
	err    error
	closed bool
}

// Next advances to the next entry.
func (s *seqIterator) Next(context.Context) bool {
	if s.closed || s.err != nil {
		return false
	}
	entry, err, ok := s.next()
	if !ok {
		return false
	}
	if err != nil {
		s.err = err
		return false
	}
	s.cur = entry
	return true
}

// Key returns the current key.
func (s *seqIterator) Key() string { return s.cur.Key }

// Value returns the current value.
func (s *seqIterator) Value() []byte { return s.cur.Value }

// Version returns the current entry's version.
func (s *seqIterator) Version() Version { return s.cur.Version }

// Err returns the error that ended the enumeration, if any.
func (s *seqIterator) Err() error { return s.err }

// Close stops pulling from the sequence, releasing the goroutine behind it.
func (s *seqIterator) Close() error {
	if !s.closed {
		s.closed = true
		s.stop()
	}
	return nil
}

// Collect gathers up to limit entries from a sequence.
//
// It takes its own limit rather than trusting the sequence to be bounded,
// because collecting into memory is exactly where an unbounded enumeration
// stops being slow and starts being fatal. A non-positive limit is an error.
func Collect(seq PairVisitor[ScanEntry, error], limit int) ([]ScanEntry, error) {
	if limit <= 0 {
		return nil, newErr(OpScan, "", KindInvalid,
			wrapf(ErrInvalidArgument, "Collect requires a positive limit"))
	}
	out := make([]ScanEntry, 0, min(limit, 1024))

	advance, finish := sequtil.Pull2(seq)
	defer finish()
	for {
		entry, err, available := advance()
		if !available {
			break
		}

		if err != nil {
			return out, err
		}
		out = append(out, entry)
		if len(out) >= limit {
			break
		}

	}
	finish()

	return out, nil
}

// CollectKeys gathers up to limit keys from a key sequence.
func CollectKeys(seq PairVisitor[string, error], limit int) ([]string, error) {
	if limit <= 0 {
		return nil, newErr(OpScan, "", KindInvalid,
			wrapf(ErrInvalidArgument, "CollectKeys requires a positive limit"))
	}
	out := make([]string, 0, min(limit, 1024))

	advance2, finish2 := sequtil.Pull2(seq)
	defer finish2()
	for {
		key, err, available2 := advance2()
		if !available2 {
			break
		}

		if err != nil {
			return out, err
		}
		out = append(out, key)
		if len(out) >= limit {
			break
		}

	}
	finish2()

	return out, nil
}

// scanError returns a sequence that yields nothing but the given error. Stores
// use it to report an invalid option, which a sequence cannot otherwise do
// before iteration starts.
func scanError(err error) PairVisitor[ScanEntry, error] {
	return func(yield func(ScanEntry, error) bool) {
		yield(ScanEntry{}, err)
	}
}

// keyScanError is scanError for key-only enumerations.
func keyScanError(err error) PairVisitor[string, error] {
	return func(yield func(string, error) bool) {
		yield("", err)
	}
}

// ScanError returns a scan sequence that yields only err.
//
// It is exported for driver authors: an invalid [ScanOptions] must be reported,
// and a sequence has no way to report anything before its first element.
func ScanError(err error) PairVisitor[ScanEntry, error] { return scanError(err) }

// KeyScanError returns a key sequence that yields only err.
func KeyScanError(err error) PairVisitor[string, error] { return keyScanError(err) }

// ScannerOf returns the enumeration a feature set offers, whichever shape it
// takes.
//
// CapScan is implied by a sequence or by an iterator, and a store may have
// either. A wrapper that builds its own enumeration on the sequence alone
// therefore advertises a scan it cannot perform over a store that offers only
// an iterator, which [CheckDescriptorConsistency] reports and which no store in
// this repository happens to be. Asking here instead of at each wrapper keeps
// the two shapes one question.
func ScannerOf(f FeatureSet) (Scanner, bool) {
	if sc, ok := f.Scanner(); ok {
		return sc, true
	}
	if it, ok := f.IteratorScanner(); ok {
		return scansByIterator{it}, true
	}
	return nil, false
}

// scansByIterator presents an [IteratorScanner] as a [Scanner].
type scansByIterator struct{ inner IteratorScanner }

// Scan yields the entries of an iterator as a sequence.
func (a scansByIterator) Scan(ctx context.Context, o ScanOptions) PairVisitor[ScanEntry, error] {
	it, err := a.inner.NewIterator(ctx, o)
	if err != nil {
		return ScanError(err)
	}
	return SeqIter(ctx, it)
}

// Keys yields the keys of an iterator as a sequence.
//
// Values are not asked for, because a caller who wanted them asked Scan, and an
// iterator built to carry them reads what this sequence then throws away.
func (a scansByIterator) Keys(ctx context.Context, o ScanOptions) PairVisitor[string, error] {
	o.Values = false
	it, err := a.inner.NewIterator(ctx, o)
	if err != nil {
		return KeyScanError(err)
	}
	return func(yield func(string, error) bool) {

		advance3, finish3 := sequtil.Pull2(SeqIter(ctx, it))
		defer finish3()
		for {
			entry, err, available3 := advance3()
			if !available3 {
				break
			}

			if !yield(entry.Key, err) {
				return
			}

		}
		finish3()

	}
}
