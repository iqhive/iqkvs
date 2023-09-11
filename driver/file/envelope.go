package file

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"hash/crc32"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// The on-disk format.
//
// Every file begins with a fixed-size header, followed by the key and then the
// value. The key is stored because the filename is a digest of it, and an
// enumeration has to return what the caller wrote.
//
//	offset  size  field
//	0       4     magic, "IQF1"
//	4       1     format version
//	5       1     flags, reserved and zero
//	6       2     key length, big-endian
//	8       4     value length, big-endian
//	12      4     CRC-32C of everything but these four bytes
//	16      8     expiry, unix seconds, 0 for none
//	24      8     version, incremented on every write to the key
//	32      8     birth, redrawn whenever the key is created
//	40      ...   key
//	...     ...   value
//
// The version and the birth together form the version token. The version alone
// would let a key deleted and rewritten present the token it had before, and a
// compare-and-swap holding that token would succeed against a value it never
// read.
//
// Everything is big-endian so that a directory written on one machine reads
// correctly on another.
const (
	headerSize    = 40
	formatVersion = 1

	maxKeyBytes   = math.MaxUint16
	maxValueBytes = math.MaxUint32 - headerSize
)

// magic is the first four bytes of every file. A file that does not begin with
// it is not ours, and is reported as corrupt rather than parsed.
func magic() [4]byte { return [4]byte{'I', 'Q', 'F', '1'} }

// castagnoli is the checksum polynomial. It has hardware support on every
// architecture this runs on, which is why the checksum is affordable on the
// read path.
func castagnoli() *crc32.Table { return crc32.MakeTable(crc32.Castagnoli) }

// record is one decoded file.
type record struct {
	key       string
	value     []byte
	expiresAt int64 // unix seconds, 0 for none
	version   uint64
	birth     uint64
}

// encode renders a record as the bytes of its file.
func encode(r record) ([]byte, error) {
	if len(r.key) > maxKeyBytes {
		return nil, fmt.Errorf("%w: file: the key is %d bytes; the format holds %d",
			iqkvs.ErrKeyTooLarge, len(r.key), maxKeyBytes)
	}
	if len(r.value) > maxValueBytes {
		return nil, fmt.Errorf("%w: file: the value is %d bytes; the format holds %d",
			iqkvs.ErrValueTooLarge, len(r.value), maxValueBytes)
	}

	buf := make([]byte, headerSize+len(r.key)+len(r.value))

	m := magic()
	copy(buf[0:4], m[:])
	buf[4] = formatVersion
	buf[5] = 0
	// The two lengths were bounded above, and the expiry is stored as the bits
	// it has: a negative one means the file is from before the epoch or is
	// damaged, and either way it reads back as already expired.
	binary.BigEndian.PutUint16(buf[6:8], uint16(len(r.key)))    //nolint:gosec // bounded by maxKeyBytes above
	binary.BigEndian.PutUint32(buf[8:12], uint32(len(r.value))) //nolint:gosec // bounded by maxValueBytes above
	binary.BigEndian.PutUint64(buf[16:24], uint64(r.expiresAt)) //nolint:gosec // the bits are stored as they are, and read back the same way
	binary.BigEndian.PutUint64(buf[24:32], r.version)
	binary.BigEndian.PutUint64(buf[32:40], r.birth)
	copy(buf[headerSize:], r.key)
	copy(buf[headerSize+len(r.key):], r.value)

	binary.BigEndian.PutUint32(buf[12:16], checksum(buf))
	return buf, nil
}

// checksum computes the CRC over the whole file with the checksum field read
// as zero, so that encoding and verification cannot disagree about which bytes
// are covered.
func checksum(buf []byte) uint32 {
	table := castagnoli()
	sum := crc32.Checksum(buf[0:12], table)
	var zeroes [4]byte
	sum = crc32.Update(sum, table, zeroes[:])
	return crc32.Update(sum, table, buf[16:])
}

// decode reads a file's bytes.
//
// Every failure is [iqkvs.ErrCorrupt]. A truncated file, a file from another
// program, a bit flipped on disk and a file from a future format version are
// all the same thing to a caller: this file cannot be trusted, and the value
// it holds is not the one that was written.
//
// The returned key and value alias buf. The store copies them before handing
// either to a caller.
func decode(buf []byte) (record, error) {
	if len(buf) < headerSize {
		return record{}, fmt.Errorf("%w: file: the file is %d bytes; the header alone is %d",
			iqkvs.ErrCorrupt, len(buf), headerSize)
	}
	m := magic()
	if buf[0] != m[0] || buf[1] != m[1] || buf[2] != m[2] || buf[3] != m[3] {
		return record{}, fmt.Errorf("%w: file: the file does not begin with the format's magic bytes",
			iqkvs.ErrCorrupt)
	}
	if buf[4] != formatVersion {
		return record{}, fmt.Errorf("%w: file: the file is format version %d; this build reads version %d",
			iqkvs.ErrCorrupt, buf[4], formatVersion)
	}
	if buf[5] != 0 {
		return record{}, fmt.Errorf("%w: file: the file sets reserved flags (%#02x), so it was written by something newer",
			iqkvs.ErrCorrupt, buf[5])
	}

	keyLen := int(binary.BigEndian.Uint16(buf[6:8]))
	valueLen := int(binary.BigEndian.Uint32(buf[8:12]))
	// The lengths come from the file, so they are checked before they are used
	// to slice it. A truncated file otherwise panics here rather than
	// reporting the corruption it is.
	if want := headerSize + keyLen + valueLen; len(buf) != want {
		return record{}, fmt.Errorf("%w: file: the file is %d bytes; its header describes %d",
			iqkvs.ErrCorrupt, len(buf), want)
	}
	if got, want := binary.BigEndian.Uint32(buf[12:16]), checksum(buf); got != want {
		return record{}, fmt.Errorf("%w: file: the checksum is %#08x; the contents give %#08x",
			iqkvs.ErrCorrupt, got, want)
	}

	return record{
		key:       string(buf[headerSize : headerSize+keyLen]),
		value:     buf[headerSize+keyLen:],
		expiresAt: int64(binary.BigEndian.Uint64(buf[16:24])), //nolint:gosec // reinterpreted, not converted: see encode
		version:   binary.BigEndian.Uint64(buf[24:32]),
		birth:     binary.BigEndian.Uint64(buf[32:40]),
	}, nil
}

// decodeHeaderOnly reads the parts an enumeration needs without the value.
//
// A scan that does not ask for values reads the header and the key, and stops.
// It cannot verify the checksum, which covers the value too, so it reports what
// it read and leaves verification to whoever asks for the value.
func decodeHeaderOnly(buf []byte) (key string, expiresAt int64, version, birth uint64, err error) {
	if len(buf) < headerSize {
		return "", 0, 0, 0, fmt.Errorf("%w: file: the file is %d bytes; the header alone is %d",
			iqkvs.ErrCorrupt, len(buf), headerSize)
	}
	m := magic()
	if buf[0] != m[0] || buf[1] != m[1] || buf[2] != m[2] || buf[3] != m[3] {
		return "", 0, 0, 0, fmt.Errorf("%w: file: the file does not begin with the format's magic bytes",
			iqkvs.ErrCorrupt)
	}
	if buf[4] != formatVersion {
		return "", 0, 0, 0, fmt.Errorf("%w: file: the file is format version %d; this build reads version %d",
			iqkvs.ErrCorrupt, buf[4], formatVersion)
	}
	keyLen := int(binary.BigEndian.Uint16(buf[6:8]))
	if len(buf) < headerSize+keyLen {
		return "", 0, 0, 0, fmt.Errorf("%w: file: the header describes a %d-byte key that is not there",
			iqkvs.ErrCorrupt, keyLen)
	}
	return string(buf[headerSize : headerSize+keyLen]),
		int64(binary.BigEndian.Uint64(buf[16:24])), //nolint:gosec // reinterpreted, not converted: see encode
		binary.BigEndian.Uint64(buf[24:32]),
		binary.BigEndian.Uint64(buf[32:40]),
		nil
}

// manifestName records the format and the layout of the directory.
const manifestName = "MANIFEST"

// manifest is what the directory says about itself.
type manifest struct {
	format int
	fanout int
}

// readOrCreateManifest settles the layout of a directory.
//
// A directory written with one fan-out and opened with another would put new
// files where old ones are not looked for: the store would appear to have lost
// half its data, and would appear to have it back if reopened with the original
// setting. The manifest turns that into an error at open time.
func readOrCreateManifest(dir string, want manifest, mode fs.FileMode, readOnly bool) (manifest, error) {
	path := filepath.Join(dir, manifestName)

	f, err := os.Open(path)
	switch {
	case err == nil:
		defer f.Close()
		got, err := parseManifest(bufio.NewScanner(f))
		if err != nil {
			return manifest{}, fmt.Errorf("%w: file: %s: %w", iqkvs.ErrCorrupt, path, err)
		}
		if got.format != want.format {
			return manifest{}, fmt.Errorf(
				"%w: file: %s was written in format %d; this build reads format %d",
				iqkvs.ErrCorrupt, dir, got.format, want.format)
		}
		if got.fanout != want.fanout {
			return manifest{}, fmt.Errorf(
				"%w: file: %s was written with a fan-out of %d and is being opened with %d; "+
					"reopen it with Fanout %d, or copy it to a new directory",
				iqkvs.ErrInvalidArgument, dir, got.fanout, want.fanout, got.fanout)
		}
		return got, nil

	case errors.Is(err, fs.ErrNotExist):
		if readOnly {
			return manifest{}, fmt.Errorf(
				"%w: file: %s has no %s, so it is not a store this package wrote, and ReadOnly cannot create one",
				iqkvs.ErrInvalidArgument, dir, manifestName)
		}
		return want, writeManifest(path, want, mode)

	default:
		return manifest{}, fmt.Errorf("file: cannot read %s: %w", path, err)
	}
}

func parseManifest(sc *bufio.Scanner) (manifest, error) {
	var m manifest
	seen := map[string]bool{}
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, " ")
		if !ok {
			return manifest{}, fmt.Errorf("line %q is not a key and a value", line)
		}
		n, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return manifest{}, fmt.Errorf("%s is %q, which is not a number", key, value)
		}
		seen[key] = true
		switch key {
		case "format":
			m.format = n
		case "fanout":
			m.fanout = n
		default:
			// An unknown line was written by something newer. Refusing is the
			// safe answer: it may describe a layout this build cannot read.
			return manifest{}, fmt.Errorf("unknown setting %q", key)
		}
	}
	if err := sc.Err(); err != nil {
		return manifest{}, err
	}
	for _, required := range []string{"format", "fanout"} {
		if !seen[required] {
			return manifest{}, fmt.Errorf("the %s line is missing", required)
		}
	}
	return m, nil
}

// writeManifest creates the manifest, and fsyncs it: a directory whose data
// files survive a crash but whose manifest does not is one that cannot be
// reopened.
func writeManifest(path string, m manifest, mode fs.FileMode) error {
	var b strings.Builder
	b.WriteString("# iqkvs driver/file. This file records the layout of the\n")
	b.WriteString("# directory. Changing it will not move any data.\n")
	fmt.Fprintf(&b, "format %d\n", m.format)
	fmt.Fprintf(&b, "fanout %d\n", m.fanout)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			// Another store created it between the read and this write.
			return nil
		}
		return fmt.Errorf("file: cannot write %s: %w", path, err)
	}
	if _, err := f.WriteString(b.String()); err != nil {
		_ = f.Close()
		return fmt.Errorf("file: cannot write %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("file: cannot flush %s: %w", path, err)
	}
	return f.Close()
}
