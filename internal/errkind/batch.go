package errkind

import (
	"errors"

	"github.com/iqhive/iqkvs"
)

// Join is [errors.Join] with an ambiguous failure put first, where there is one.
//
// [iqkvs.IsAmbiguous] and [iqkvs.IsRetryable] read the first classification
// they find in a joined error. Joined in the order they happened, a failure
// that may be retried hid an ambiguous one behind it, and what retried on that
// answer sent again a write that may have been applied.
func Join(errs ...error) error {
	for i, err := range errs {
		if iqkvs.IsAmbiguous(err) {
			ordered := make([]error, 0, len(errs))
			ordered = append(ordered, err)
			ordered = append(ordered, errs[:i]...)
			ordered = append(ordered, errs[i+1:]...)
			return errors.Join(ordered...)
		}
	}
	return errors.Join(errs...)
}

// Batch is the error of a batch whose item i failed with errs[i], or nil where
// none did.
//
// applied says that something took effect although every item is reported
// failed, which is what a failure that names no positions can leave. The
// representative failure is an ambiguous one where there is one, for the
// reason [Join] gives.
func Batch(errs []error, applied bool) error {
	var failed []int
	var first error
	for i, err := range errs {
		if err == nil {
			continue
		}
		failed = append(failed, i)
		if first == nil || (iqkvs.IsAmbiguous(err) && !iqkvs.IsAmbiguous(first)) {
			first = err
		}
	}
	if first == nil {
		return nil
	}
	return &iqkvs.BatchError{Indexes: failed, Partial: applied || len(failed) < len(errs), Err: first}
}

// Spread records a failure of part of a batch against the items it was about.
// positions is where each item of the part is in the whole, and errs is the
// whole's. It reports whether the failure says that some of the part was
// applied.
//
// A failure that names no positions, or ones the part does not have, is
// recorded against every item of the part, because nothing says which of them
// is stored.
func Spread(errs []error, positions []int, err error) (applied bool) {
	var batch *iqkvs.BatchError
	ok := errors.As(err, &batch)
	if !ok || !names(batch, len(positions)) {
		for _, at := range positions {
			errs[at] = err
		}
		return ok && batch.Partial
	}
	for _, i := range batch.Indexes {
		errs[positions[i]] = err
	}
	return batch.Partial
}

func names(batch *iqkvs.BatchError, items int) bool {
	for _, i := range batch.Indexes {
		if i < 0 || i >= items {
			return false
		}
	}
	return len(batch.Indexes) > 0
}
