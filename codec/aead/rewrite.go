package aead

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// RewriteReport says what a rewrite did.
//
// It is returned rather than logged, because the numbers are what a caller
// decides the next step from: a rewrite that converted nothing and skipped
// everything has already been run, and one that left conflicts behind has keys
// somebody else was writing at the same time and is worth running again.
type RewriteReport struct {
	// Seen is how many keys the enumeration yielded.
	Seen int
	// Rewritten is how many values were written back under the primary key.
	Rewritten int
	// AlreadyPrimary is how many were already under it and were left alone.
	AlreadyPrimary int
	// Conflicts is how many were changed by somebody else between the read and
	// the write, and so were left as they were.
	Conflicts int
	// Unreadable is how many could not be opened by any key in the ring. They
	// are left untouched, because a value this keyring cannot read is not one
	// it should overwrite.
	Unreadable int
}

// Rewrite re-encrypts under the primary key every value an enumeration yields.
//
// Rotation in this package is by key identifier and costs nothing at the moment
// it happens: a new primary writes new values, old values keep naming the key
// that wrote them, and both are readable while the old key stays in the ring.
// What that leaves is values under a key a caller means to retire, and moving
// them is a write to every one of them. the wrapper contract asks for this helper
// rather than an implicit rewrite for that reason: a store-wide rewrite is a
// cost and a risk, and a caller decides when to pay it, over which keys, and
// how far to get before stopping.
//
// Each value is written back with a compare-and-swap against the bytes that
// were read, so a value somebody else changed in between is left as they wrote
// it and counted as a conflict rather than overwritten. A store without value
// comparison is refused rather than served with a read-then-write that could
// lose a write: the point of this helper is that it does not lose data.
//
// The enumeration is the caller's, because which keys to move and in what order
// is their decision: a scan of everything, a prefix, or a list they already
// have. Cancelling the context stops the rewrite where it is, and what has been
// written stays written, which is what makes it resumable.
func Rewrite(ctx context.Context, store iqkvs.Store, transform codec.Transform,
	keys iter.Seq2[string, error],
) (RewriteReport, error) {
	var report RewriteReport

	rotating, ok := transform.(interface {
		primaryID() string
		idOf(src []byte) (string, error)
	})
	if !ok {
		return report, invalid("this transform is not one of this package's, so it names no key")
	}
	cas, ok := iqkvs.FeaturesOf(store).ValueCompareAndSwapper()
	if !ok {
		return report, fmt.Errorf("%w: aead: this store cannot compare values, so a rewrite "+
			"could only read and write, which loses a write made in between", iqkvs.ErrUnsupported)
	}

	primary := rotating.primaryID()
	for key, err := range keys {
		if err != nil {
			return report, err
		}
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		report.Seen++

		stored, found, err := store.Get(ctx, key)
		if err != nil {
			return report, err
		}
		if !found {
			// Removed between the enumeration and the read, which is a key that
			// no longer needs moving.
			continue
		}

		id, err := rotating.idOf(stored)
		switch {
		case err != nil:
			report.Unreadable++
			continue
		case id == primary:
			report.AlreadyPrimary++
			continue
		}

		plain, err := transform.Reverse(nil, stored)
		if err != nil {
			report.Unreadable++
			continue
		}
		sealed, err := transform.Apply(nil, plain)
		if err != nil {
			return report, err
		}

		swapped, err := cas.CompareAndSwapValue(ctx, key, stored, sealed, iqkvs.WriteOptions{PreserveTTL: true})
		switch {
		case err != nil && errors.Is(err, iqkvs.ErrUnsupported):
			return report, err
		case err != nil:
			return report, err
		case !swapped:
			report.Conflicts++
		default:
			report.Rewritten++
		}
	}
	return report, nil
}

// primaryID returns the identifier new values are written under.
func (t transform) primaryID() string { return t.ring.Primary.ID }

// idOf returns the key identifier a stored value names, without opening it.
//
// Reading the identifier is not reading the value: the identifier is in the
// clear because it says which key to reach for, and a rewrite needs it to know
// which values are already under the primary and can be left alone.
func (t transform) idOf(src []byte) (string, error) {
	if len(src) < 2 {
		return "", corrupt("the value is too short to carry an envelope", nil)
	}
	if src[0] != envelopeVersion {
		return "", corrupt("the envelope version is not this build's", nil)
	}
	head := 2 + int(src[1])
	if len(src) < head {
		return "", corrupt("the value is too short to carry its key identifier", nil)
	}
	return string(src[2:head]), nil
}
