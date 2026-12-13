package errkind

import (
	"context"
	"errors"

	"github.com/iqhive/iqkvs"
)

// callerError marks an error the caller's own function returned.
//
// A pointer of this package's own, because a store passes a callback's error
// back among its own and the two have to be told apart afterwards. Comparing
// the errors themselves would not do it: an error of an uncomparable type, as
// a slice of validation failures is, equals nothing, itself included.
type callerError struct{ err error }

func (e *callerError) Error() string { return e.err.Error() }
func (e *callerError) Unwrap() error { return e.err }

// FromCaller marks err as one the caller's own function returned.
func FromCaller(err error) error {
	if err == nil {
		return nil
	}
	return &callerError{err: err}
}

// Callers reports whether err is, or wraps, one [FromCaller] marked. Such a
// failure says nothing about a backend, whatever it is classified as.
func Callers(err error) bool {
	var marked *callerError
	return errors.As(err, &marked)
}

// Unmark returns the caller's own error where a store returned it as it was
// given it, so that a caller who compares what they get back with what they
// returned is not shown the mark.
func Unmark(err error) error {
	if e, ok := err.(*callerError); ok { //nolint:errorlint // deliberate: a mark inside another error is left where it is
		return e.err
	}
	return err
}

// View is fn with its errors marked, for a store's View.
//
// A nil fn is passed on as it is, because what to say about one is the store's
// to decide.
func View(fn func([]byte) error) func([]byte) error {
	if fn == nil {
		return nil
	}
	return func(value []byte) error { return FromCaller(fn(value)) }
}

// Txn is fn with its errors marked, for a store's Txn.
//
// An error returned after one of the transaction's own operations failed in a
// way counts accepts is not marked: what fn made of that failure is still
// evidence about the backend, whether or not fn kept the failure in its chain.
func Txn(fn func(iqkvs.Tx) error, counts func(iqkvs.ErrorKind) bool) func(iqkvs.Tx) error {
	if fn == nil {
		return nil
	}
	return func(tx iqkvs.Tx) error {
		watched := &watchedTx{tx: tx, counts: counts}
		var handle iqkvs.Tx = watched
		if inner, ok := tx.(contexter); ok {
			handle = contextTx{watchedTx: watched, contexter: inner}
		}
		err := fn(handle)
		if watched.failed {
			return err
		}
		return FromCaller(err)
	}
}

// contexter is the assertion the drivers document for reaching a transaction's
// own context from inside it.
type contexter interface{ Context() context.Context }

// contextTx keeps that assertion working through a [watchedTx], and is apart
// from it so that a transaction with no context to give does not claim one.
type contextTx struct {
	*watchedTx
	contexter
}

// watchedTx is a transaction that remembers whether the backend failed it.
type watchedTx struct {
	tx     iqkvs.Tx
	counts func(iqkvs.ErrorKind) bool
	failed bool
}

func (t *watchedTx) saw(err error) error {
	if err != nil && t.counts(Of(err)) {
		t.failed = true
	}
	return err
}

// Get reads through the transaction.
func (t *watchedTx) Get(key string) ([]byte, bool, error) {
	value, found, err := t.tx.Get(key)
	return value, found, t.saw(err)
}

// Set writes through the transaction.
func (t *watchedTx) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	return t.saw(t.tx.Set(key, value, o))
}

// Delete removes through the transaction.
func (t *watchedTx) Delete(key string) error { return t.saw(t.tx.Delete(key)) }
