package arena

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"

	"github.com/iqhive/iqkvs"
)

// The image format.
//
// An arena is a flat buffer with no internal pointers, so an image is a header
// followed by the buffer, byte for byte. There is no per-entry framing to parse
// and nothing to relocate, which is what makes a warm restart a read rather
// than a rebuild.
//
//	offset  size  field
//	0       8     magic, "IQKVSAR1"
//	8       2     format version
//	10      2     byte-order mark, 0xFEFF
//	12      4     flags, reserved and zero
//	16      8     payload length in bytes
//	24      8     entry count
//	32      8     waste in bytes, padding and superseded values
//	40      4     CRC-32C of the payload
//	44      4     CRC-32C of the header, with these four bytes read as zero
//	48      16    reserved, zero
//	64      ...   the arena's bytes
//
// Every field is big-endian, so an image written on one architecture reads on
// another. The byte-order mark is a redundant statement of that: a reader that
// took the fields the other way round sees 0xFFFE and refuses the image rather
// than silently reading a length of 2^56.
//
// The header is sixty-four bytes because that puts the arena's first byte on a
// cache-line boundary, which matters when an image is mapped rather than read,
// and because the sixteen reserved bytes leave room for fields the format has
// not needed yet. Reserved bytes and undefined flags must be zero: a reader
// that finds a bit it does not understand refuses the image, because the
// alternative is interpreting a file written by a version that meant something
// by it.
const (
	// HeaderSize is the size of an image header in bytes.
	HeaderSize = 64

	// formatVersion is the version this package writes. A reader accepts only
	// this version: images are snapshots, not archives, and a store that cannot
	// read an image rebuilds from its source instead of guessing.
	formatVersion = 1

	// byteOrderMark reads as 0xFEFF when the header is read big-endian and as
	// 0xFFFE when it is not.
	byteOrderMark = 0xFEFF

	// The header's field offsets, named so that the writer and the reader
	// cannot drift apart.
	offVersion    = 8
	offByteOrder  = 10
	offFlags      = 12
	offPayloadLen = 16
	offEntries    = 24
	offWaste      = 32
	offPayloadCRC = 40
	offHeaderCRC  = 44
	offReserved   = 48
)

// magic is the first eight bytes of every image. A stream that does not begin
// with it is not ours, and is refused rather than parsed.
func magic() [8]byte { return [8]byte{'I', 'Q', 'K', 'V', 'S', 'A', 'R', '1'} }

// castagnoli is the checksum polynomial. It has hardware support on every
// architecture this runs on, which is what makes checksumming a gigabyte image
// on load affordable. The table is built per call rather than held in a package
// variable; the standard library caches this particular one internally, so the
// call is a load rather than a computation.
func castagnoli() *crc32.Table { return crc32.MakeTable(crc32.Castagnoli) }

// Header describes an image.
//
// The counts are the writer's own statistics rather than anything the format
// needs in order to be parsed. They are in the header because a tool that wants
// to know how many entries an image holds, or how much of it is waste, should
// not have to load a gigabyte to find out.
//
// Every count is nevertheless checked against the payload before a reader
// hands the header back, because a caller reading a statistic out of a
// sixty-four byte header is going to size something from it, and a number the
// payload could not possibly support is damage however plausible it looks.
type Header struct {
	// Version is the format version. [ReadImage] fills it in; a caller writing
	// an image does not choose it.
	Version uint16
	// Flags is reserved for future use and must be zero.
	Flags uint32
	// PayloadLen is the length of the arena that follows the header.
	PayloadLen uint64
	// Entries is how many entries the index that accompanies this arena holds.
	// It is never larger than PayloadLen: every entry but one contributes at
	// least a byte of key, and the arena's padding byte pays for the entry
	// whose key is empty.
	Entries uint64
	// Waste is how many of the payload's bytes no live entry references.
	Waste uint64
	// PayloadCRC is the CRC-32C of the payload.
	PayloadCRC uint32
}

// MarshalBinary renders the header as its sixty-four bytes.
//
// It validates first, so that this package can never write an image it would
// itself refuse to read. A format whose writer and reader disagree about what
// is legal produces files that are corrupt only on the other machine, which is
// the worst possible time to find out.
func (h Header) MarshalBinary() ([]byte, error) {
	if err := h.validate(); err != nil {
		return nil, err
	}
	buf := make([]byte, HeaderSize)
	m := magic()
	copy(buf[0:offVersion], m[:])
	binary.BigEndian.PutUint16(buf[offVersion:offByteOrder], formatVersion)
	binary.BigEndian.PutUint16(buf[offByteOrder:offFlags], byteOrderMark)
	binary.BigEndian.PutUint32(buf[offFlags:offPayloadLen], h.Flags)
	binary.BigEndian.PutUint64(buf[offPayloadLen:offEntries], h.PayloadLen)
	binary.BigEndian.PutUint64(buf[offEntries:offWaste], h.Entries)
	binary.BigEndian.PutUint64(buf[offWaste:offPayloadCRC], h.Waste)
	binary.BigEndian.PutUint32(buf[offPayloadCRC:offHeaderCRC], h.PayloadCRC)
	binary.BigEndian.PutUint32(buf[offHeaderCRC:offReserved], headerChecksum(buf))
	return buf, nil
}

// UnmarshalBinary parses a header and refuses anything it does not recognise.
//
// Every rejection is [iqkvs.ErrCorrupt]. A truncated stream, a file from
// another program, a bit flipped on disk and an image from a future version of
// the format are indistinguishable to a reader, and treating them alike is what
// stops this function from ever interpreting bytes it does not understand.
func (h *Header) UnmarshalBinary(data []byte) error {
	if len(data) < HeaderSize {
		return fmt.Errorf("%w: arena: an image header is %d bytes, this stream has %d",
			iqkvs.ErrCorrupt, HeaderSize, len(data))
	}
	buf := data[:HeaderSize]
	m := magic()
	if !bytes.Equal(buf[0:offVersion], m[:]) {
		return fmt.Errorf("%w: arena: not an arena image", iqkvs.ErrCorrupt)
	}
	version := binary.BigEndian.Uint16(buf[offVersion:offByteOrder])
	if version != formatVersion {
		return fmt.Errorf("%w: arena: image format version %d, this build writes and reads %d",
			iqkvs.ErrCorrupt, version, formatVersion)
	}
	if order := binary.BigEndian.Uint16(buf[offByteOrder:offFlags]); order != byteOrderMark {
		return fmt.Errorf("%w: arena: byte-order mark reads %#04x, so this image is not big-endian",
			iqkvs.ErrCorrupt, order)
	}
	if stored := binary.BigEndian.Uint32(buf[offHeaderCRC:offReserved]); stored != headerChecksum(buf) {
		return fmt.Errorf("%w: arena: the image header does not match its checksum", iqkvs.ErrCorrupt)
	}
	// The reserved bytes are checked after the checksum, so that damage is
	// reported as damage rather than as a version this build cannot read.
	for _, b := range buf[offReserved:HeaderSize] {
		if b != 0 {
			return fmt.Errorf("%w: arena: the header's reserved bytes are not zero", iqkvs.ErrCorrupt)
		}
	}
	parsed := Header{
		Version:    version,
		Flags:      binary.BigEndian.Uint32(buf[offFlags:offPayloadLen]),
		PayloadLen: binary.BigEndian.Uint64(buf[offPayloadLen:offEntries]),
		Entries:    binary.BigEndian.Uint64(buf[offEntries:offWaste]),
		Waste:      binary.BigEndian.Uint64(buf[offWaste:offPayloadCRC]),
		PayloadCRC: binary.BigEndian.Uint32(buf[offPayloadCRC:offHeaderCRC]),
	}
	if err := parsed.validate(); err != nil {
		return err
	}
	*h = parsed
	return nil
}

// validate holds the rules both directions obey.
func (h Header) validate() error {
	if h.Version != 0 && h.Version != formatVersion {
		return fmt.Errorf("%w: arena: image format version %d, this build writes and reads %d",
			iqkvs.ErrCorrupt, h.Version, formatVersion)
	}
	if h.Flags != 0 {
		return fmt.Errorf("%w: arena: unknown header flags %#08x", iqkvs.ErrCorrupt, h.Flags)
	}
	if h.PayloadLen == 0 {
		return fmt.Errorf("%w: arena: an image's arena is never empty, it always holds its padding byte",
			iqkvs.ErrCorrupt)
	}
	if h.PayloadLen > maxArenaBytes {
		return fmt.Errorf("%w: arena: an image of %d bytes is beyond the %d a reference can address",
			iqkvs.ErrCorrupt, h.PayloadLen, maxArenaBytes)
	}
	// An arena of n bytes cannot describe more than n entries: distinct keys
	// cannot both be empty, so every entry but one occupies at least one byte,
	// and the padding byte covers the one whose key is empty. Refusing a
	// larger count costs a comparison and stops a reader sizing an index from
	// a number an attacker or a damaged disk chose.
	if h.Entries > h.PayloadLen {
		return fmt.Errorf("%w: arena: %d entries in an arena of %d bytes",
			iqkvs.ErrCorrupt, h.Entries, h.PayloadLen)
	}
	if h.Waste > h.PayloadLen {
		return fmt.Errorf("%w: arena: %d bytes of waste in an arena of %d",
			iqkvs.ErrCorrupt, h.Waste, h.PayloadLen)
	}
	return nil
}

// headerChecksum computes the CRC over the header with its own checksum field
// read as zero, so that writing and verifying cannot disagree about which bytes
// are covered.
func headerChecksum(buf []byte) uint32 {
	table := castagnoli()
	sum := crc32.Checksum(buf[0:offHeaderCRC], table)
	var zeroes [4]byte
	sum = crc32.Update(sum, table, zeroes[:])
	return crc32.Update(sum, table, buf[offReserved:HeaderSize])
}

// WriteImage writes a as an image, with entries and waste recorded in the
// header as statistics.
//
// The length and the checksum of the payload are computed here rather than
// taken from the caller, because they describe the bytes actually written and
// a caller cannot be in a position to contradict them.
func WriteImage(w io.Writer, a *Arena, entries, waste uint64) error {
	h := Header{
		Version:    formatVersion,
		PayloadLen: uint64(len(a.buf)),
		Entries:    entries,
		Waste:      waste,
		PayloadCRC: crc32.Checksum(a.buf, castagnoli()),
	}
	head, err := h.MarshalBinary()
	if err != nil {
		return err
	}
	if _, err := w.Write(head); err != nil {
		return fmt.Errorf("arena: writing the image header: %w", err)
	}
	if _, err := w.Write(a.buf); err != nil {
		return fmt.Errorf("arena: writing the image payload: %w", err)
	}
	return nil
}

// ReadImage reads an image written by [WriteImage].
//
// It refuses anything it does not recognise, and it does so before trusting the
// header's own numbers: the payload is read incrementally through a limit
// rather than into a buffer sized by the claimed length, so a header claiming a
// terabyte costs a short read and an error rather than a terabyte of memory.
// Anything the reader supplies beyond the payload is left for the caller, so an
// image may be embedded in a larger stream.
//
// A stream that is not an image, or one that is damaged, is
// [iqkvs.ErrCorrupt]. An error from the reader itself is returned as it is,
// because a network that timed out has not told us anything about the bytes.
func ReadImage(r io.Reader) (*Arena, Header, error) {
	var head [HeaderSize]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, Header{}, readError("the image header", err)
	}
	var h Header
	if err := h.UnmarshalBinary(head[:]); err != nil {
		return nil, Header{}, err
	}

	// The buffer is pre-grown to a megabyte at most, whatever the header
	// claims, so that a header inventing a terabyte costs a short read and an
	// error rather than a terabyte of memory. Everything beyond that is grown
	// as bytes actually arrive.
	var payload bytes.Buffer
	payload.Grow(int(min(h.PayloadLen, 1<<20)))
	//nolint:gosec // PayloadLen was bounded by maxArenaBytes above, so it fits an int64
	if _, err := payload.ReadFrom(io.LimitReader(r, int64(h.PayloadLen))); err != nil {
		return nil, Header{}, readError("the image payload", err)
	}
	if uint64(payload.Len()) != h.PayloadLen { //nolint:gosec // a buffer's length is never negative
		return nil, Header{}, fmt.Errorf("%w: arena: the image claims %d bytes of arena and carries %d",
			iqkvs.ErrCorrupt, h.PayloadLen, payload.Len())
	}
	buf := slices.Clip(payload.Bytes())
	if sum := crc32.Checksum(buf, castagnoli()); sum != h.PayloadCRC {
		return nil, Header{}, fmt.Errorf("%w: arena: the image payload does not match its checksum",
			iqkvs.ErrCorrupt)
	}
	a, err := New(buf)
	if err != nil {
		return nil, Header{}, err
	}
	return a, h, nil
}

// ParseImage validates an image that is already in memory and returns its
// arena over data itself, without copying.
//
// It is ReadImage for a caller holding the whole image, such as a file read into
// memory, and it refuses exactly what ReadImage refuses. The arena aliases data
// and nothing here writes to it. The caller keeps data valid, and unchanged by
// anything else, for as long as it uses the arena: the checksum says what the
// bytes were when they were checked. Bytes after the payload are ignored, as ReadImage leaves them unread.
func ParseImage(data []byte) (*Arena, Header, error) {
	if len(data) < HeaderSize {
		return nil, Header{}, fmt.Errorf("%w: arena: the image ends inside the image header", iqkvs.ErrCorrupt)
	}
	var h Header
	if err := h.UnmarshalBinary(data[:HeaderSize]); err != nil {
		return nil, Header{}, err
	}
	rest := uint64(len(data) - HeaderSize) //nolint:gosec // a slice length is never negative
	if rest < h.PayloadLen {
		return nil, Header{}, fmt.Errorf("%w: arena: the image claims %d bytes of arena and carries %d",
			iqkvs.ErrCorrupt, h.PayloadLen, rest)
	}
	buf := data[HeaderSize : HeaderSize+h.PayloadLen : HeaderSize+h.PayloadLen]
	if sum := crc32.Checksum(buf, castagnoli()); sum != h.PayloadCRC {
		return nil, Header{}, fmt.Errorf("%w: arena: the image payload does not match its checksum",
			iqkvs.ErrCorrupt)
	}
	a, err := New(buf)
	if err != nil {
		return nil, Header{}, err
	}
	return a, h, nil
}

// readError classifies a failure to read part of an image. A short stream is
// damage; anything else belongs to the reader and is passed through so that a
// cancelled context or a broken connection is not misreported as a corrupt
// file.
func readError(what string, err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: arena: the image ends inside %s", iqkvs.ErrCorrupt, what)
	}
	return fmt.Errorf("arena: reading %s: %w", what, err)
}
