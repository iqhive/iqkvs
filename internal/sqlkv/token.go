package sqlkv

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"

	"github.com/iqhive/iqkvs"
)

// StoreTag is the first eight bytes of the meta table's store_id. It goes
// into every version token and every cursor, so that one store's token is
// refused by another store over another table, another database or a
// restored copy whose store_id was rotated.
type StoreTag [8]byte

// storeIDBytes is the length of store_id: 16 random bytes, written once when
// the meta row is created.
const storeIDBytes = 16

// TagOf derives a store's tag from its store_id, which must be 16 bytes. A
// store_id of any other length is a meta row this driver did not write.
func TagOf(storeID []byte) (StoreTag, error) {
	var tag StoreTag
	if len(storeID) != storeIDBytes {
		return tag, fmt.Errorf("%w: sqlkv: the meta table's store_id is %d bytes; it is %d",
			iqkvs.ErrInvalidArgument, len(storeID), storeIDBytes)
	}
	copy(tag[:], storeID)
	return tag, nil
}

// The token layout: a version byte, the store's tag, the life and the write
// counter, both big-endian.
const (
	tokenVersion = 0x01
	tokenLen     = 1 + len(StoreTag{}) + 8 + 8
)

// AppendToken appends a version token to dst: 0x01, the store's tag, life and
// ver, big-endian, 25 bytes in all.
func AppendToken(dst []byte, tag StoreTag, life, ver int64) []byte {
	dst = append(dst, tokenVersion)
	dst = append(dst, tag[:]...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(life)) //nolint:gosec // G115: the bits, not the number, are stored
	return binary.BigEndian.AppendUint64(dst, uint64(ver)) //nolint:gosec // G115: the bits, not the number, are stored
}

// ParseToken reads a version token this store produced.
//
// Everything that cannot be one is [iqkvs.ErrInvalidVersion], before any
// input or output: a version from another driver, a token of the wrong
// length or format, one from another store, and one whose life or write
// counter no row of this layout can carry (a life of zero, a counter below
// one). The zero version is the caller's to handle before this is reached,
// because it means "expect the key absent" rather than a version.
func ParseToken(tag StoreTag, v iqkvs.Version, driver string) (life, ver int64, err error) {
	switch {
	case v.Driver != driver:
		return 0, 0, fmt.Errorf("%w: sqlkv: the version was produced by %q, not %q",
			iqkvs.ErrInvalidVersion, v.Driver, driver)
	case len(v.Token) != tokenLen:
		return 0, 0, fmt.Errorf("%w: sqlkv: the token is %d bytes; this driver's are %d",
			iqkvs.ErrInvalidVersion, len(v.Token), tokenLen)
	case v.Token[0] != tokenVersion:
		return 0, 0, fmt.Errorf("%w: sqlkv: the token's format byte is %d", iqkvs.ErrInvalidVersion, v.Token[0])
	case !bytes.Equal(v.Token[1:1+len(tag)], tag[:]):
		return 0, 0, fmt.Errorf("%w: sqlkv: the token belongs to another store", iqkvs.ErrInvalidVersion)
	}
	life = int64(binary.BigEndian.Uint64(v.Token[1+len(tag):]))  //nolint:gosec // G115: the bits AppendToken stored
	ver = int64(binary.BigEndian.Uint64(v.Token[1+len(tag)+8:])) //nolint:gosec // G115: the bits AppendToken stored
	switch {
	case life == 0:
		return 0, 0, fmt.Errorf("%w: sqlkv: the token carries no life", iqkvs.ErrInvalidVersion)
	case ver < 1:
		return 0, 0, fmt.Errorf("%w: sqlkv: the token's write counter is below one", iqkvs.ErrInvalidVersion)
	}
	return life, ver, nil
}

// The cursor's directions.
const (
	cursorForward byte = 0
	cursorReverse byte = 1
)

// cursorHeader is the version byte, the tag and the direction.
const cursorHeader = 1 + len(StoreTag{}) + 1

// EncodeCursor returns the cursor that resumes a scan strictly after
// lastKey: base64url, unpadded, of 0x01, the store's tag, the direction and
// the key.
func EncodeCursor(tag StoreTag, reverse bool, lastKey []byte) string {
	buf := make([]byte, 0, cursorHeader+len(lastKey))
	buf = append(buf, tokenVersion)
	buf = append(buf, tag[:]...)
	dir := cursorForward
	if reverse {
		dir = cursorReverse
	}
	buf = append(buf, dir)
	buf = append(buf, lastKey...)
	return base64.RawURLEncoding.EncodeToString(buf)
}

// DecodeCursor reads a cursor this store produced. Anything else is
// [iqkvs.ErrInvalidArgument]: text that is not base64url, a cursor too short
// to carry its header, another format, another store's, or a direction that
// is neither forward nor reverse.
func DecodeCursor(tag StoreTag, s string) (reverse bool, lastKey []byte, err error) {
	buf, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return false, nil, fmt.Errorf("%w: sqlkv: the cursor is not one this store wrote", iqkvs.ErrInvalidArgument)
	}
	switch {
	case len(buf) < cursorHeader:
		return false, nil, fmt.Errorf("%w: sqlkv: the cursor is %d bytes, too short to be one",
			iqkvs.ErrInvalidArgument, len(buf))
	case buf[0] != tokenVersion:
		return false, nil, fmt.Errorf("%w: sqlkv: the cursor's format byte is %d", iqkvs.ErrInvalidArgument, buf[0])
	case !bytes.Equal(buf[1:1+len(tag)], tag[:]):
		return false, nil, fmt.Errorf("%w: sqlkv: the cursor belongs to another store", iqkvs.ErrInvalidArgument)
	}
	switch buf[cursorHeader-1] {
	case cursorForward:
	case cursorReverse:
		reverse = true
	default:
		return false, nil, fmt.Errorf("%w: sqlkv: the cursor names no direction", iqkvs.ErrInvalidArgument)
	}
	return reverse, buf[cursorHeader:], nil
}

// PrefixSuccessor returns the smallest key greater than every key that
// begins with prefix, which is the exclusive upper bound of a prefix scan:
// the prefix with its trailing 0xFF bytes removed and its last byte
// incremented. bounded is false when there is no such key, for the empty
// prefix and for one made only of 0xFF bytes, where the scan has no upper
// bound. The result is a new slice; prefix is not modified.
func PrefixSuccessor(prefix []byte) (succ []byte, bounded bool) {
	end := len(prefix)
	for end > 0 && prefix[end-1] == 0xFF {
		end--
	}
	if end == 0 {
		return nil, false
	}
	succ = bytes.Clone(prefix[:end])
	succ[end-1]++
	return succ, true
}
