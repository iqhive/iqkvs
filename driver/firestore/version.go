package firestore

import (
	"crypto/sha256"
	"encoding/binary"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// A version token is 32 bytes:
//
//	update time, Unix µs ‖ expiry, Unix µs or 0 ‖ store tag ‖ key tag
//
// The update time is what Firestore compares a precondition with, at full
// microsecond precision, and it is unique per document. It is not unique
// across documents: every document one commit writes gets the same update time,
// and a precondition naming one key's update time holds for another key the
// same commit wrote. The key tag is what refuses that: a token names one key,
// and offered for another it matches nothing.
//
// The store tag names the data rather than the Go value, so two processes
// over one collection accept each other's tokens, and a token from another
// collection, database, project or encoding is ErrInvalidVersion. The expiry
// is in the token because an unchanged update time means unchanged content,
// so whether the version's key has lapsed is decided from the token alone.
const tokenBytes = 32

// tag is eight bytes of a hash.
type tag [8]byte

// storeTagFor names the data a store reads.
func storeTagFor(collection string, enc KeyEncoding) tag {
	sum := sha256.Sum256([]byte("firestore\x00" + collection + "\x00" + string(enc)))
	return tag(sum[:8])
}

// keyTag names one key of one store.
func (t tag) keyTag(key string) tag {
	sum := sha256.Sum256(append(append([]byte("firestore-key\x00"), t[:]...), key...))
	return tag(sum[:8])
}

// versionOf is the version of a key's document.
func (s *Store) versionOf(key string, update *timestamppb.Timestamp, expiry time.Time) iqkvs.Version {
	token := make([]byte, tokenBytes)
	// Two's complement both ways: a time before the epoch is a negative
	// count, held as its bits and read back as the same count.
	binary.BigEndian.PutUint64(token[0:8], uint64(micros(update))) //nolint:gosec // bits, not a magnitude
	if !expiry.IsZero() {
		binary.BigEndian.PutUint64(token[8:16], uint64(expiry.UnixMicro()))
	}
	copy(token[16:24], s.storeTag[:])
	kt := s.storeTag.keyTag(key)
	copy(token[24:32], kt[:])
	return iqkvs.Version{Driver: driverName, Token: token}
}

// expectation is what a version passed to a conditional write asks for.
type expectation uint8

const (
	// expectAbsent is the zero version: the key must not be present.
	expectAbsent expectation = iota
	// expectAt is a token of this store for this key.
	expectAt
	// expectNothing is a token of this store for another key, which no state
	// of this key matches.
	expectNothing
)

// readVersion decodes a version for key. A version of another driver, store
// or length is ErrInvalidVersion; the zero version is not foreign, it means
// "expect absent".
func (s *Store) readVersion(op iqkvs.Operation, key string, v iqkvs.Version) (expectation, *timestamppb.Timestamp, time.Time, error) {
	if v.IsZero() {
		return expectAbsent, nil, time.Time{}, nil
	}
	if !s.ownToken(v) {
		return 0, nil, time.Time{}, driverutil.Wrap(op, driverName,
			errInvalidVersion,
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	if tag(v.Token[24:32]) != s.storeTag.keyTag(key) {
		return expectNothing, nil, time.Time{}, nil
	}
	us := int64(binary.BigEndian.Uint64(v.Token[0:8])) //nolint:gosec // bits versionOf wrote from an int64
	update := timestamppb.New(time.UnixMicro(us))
	var expiry time.Time
	if e := int64(binary.BigEndian.Uint64(v.Token[8:16])); e != 0 { //nolint:gosec // bits versionOf wrote from an int64
		expiry = time.UnixMicro(e)
	}
	return expectAt, update, expiry, nil
}

// ownToken reports whether v is a token this store could have written: this
// driver's, of the right length, with this store's tag, and with an expiry that
// is either absent or a time other than the zero time, which is how an absent
// one is held.
func (s *Store) ownToken(v iqkvs.Version) bool {
	if v.Driver != driverName || len(v.Token) != tokenBytes || tag(v.Token[16:24]) != s.storeTag {
		return false
	}
	e := int64(binary.BigEndian.Uint64(v.Token[8:16])) //nolint:gosec // bits versionOf wrote from an int64
	return e == 0 || !time.UnixMicro(e).IsZero()
}

// errInvalidVersion names neither the token nor the key.
var errInvalidVersion = wrapSentinel(iqkvs.ErrInvalidVersion,
	"the version was not produced by a firestore store over this collection")
