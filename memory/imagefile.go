package memory

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/arena"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// ImageSource says how [ReadMostly.LoadImageFile] or [Balanced.LoadImageFile]
// read an image file.
type ImageSource uint8

// The ways an image file is read.
const (
	// ImageSourceNone means nothing was read, because the load failed before
	// the file was.
	ImageSourceNone ImageSource = iota
	// ImageSourceHeap means the file was read into memory the process owns,
	// which is how every platform reads it.
	ImageSourceHeap
	// ImageSourceMapped means the file was read through a read-only memory
	// map. No load reports it now: a map cannot be defended against a program
	// rewriting the file during the load; see [ReadMostly.LoadImageFile].
	ImageSourceMapped
)

// String returns the source's name.
func (s ImageSource) String() string {
	switch s {
	case ImageSourceHeap:
		return "heap"
	case ImageSourceMapped:
		return "mapped"
	default:
		return "none"
	}
}

// LoadImageFile replaces the store's contents with the image in the file at
// path, as [ReadMostly.LoadImage] does with a reader, and reports how the file
// was read.
//
// The file is read once into memory the process owns, and the checksum is
// checked over that copy, so if another program truncates or overwrites the
// file during the load, the result is the image as it was read or an error and
// an unchanged store. A memory map gave neither guarantee: touching a page the
// file no longer reaches kills the process, and a page overwritten after the
// checksum is loaded unchecked.
//
// While the load runs, the process holds the file's contents as well as the
// store being built from them. [ReadMostly.LoadImage] holds as much and more,
// because a stream does not say how long it is and its buffer has to be grown
// as it arrives.
func (s *store) LoadImageFile(ctx context.Context, path string) (ImageSource, error) {
	if err := s.check(ctx, iqkvs.OpLoadImage); err != nil {
		return ImageSourceNone, err
	}
	data, err := readImageFile(path)
	if err != nil {
		return ImageSourceNone, s.imageErr(iqkvs.OpLoadImage, fmt.Errorf("memory: reading the image file: %w", err))
	}
	testhook.At("image.read")
	payload, head, err := arena.ParseImage(data)
	if err != nil {
		return ImageSourceHeap, s.imageErr(iqkvs.OpLoadImage, err)
	}
	testhook.At("image.checked")
	return ImageSourceHeap, s.loadPayload(payload, head)
}

// readImageFile returns the image at the start of the file, or as much of one
// as is there for [arena.ParseImage] to refuse.
//
// The header is read and checked first so that a path naming some other large
// file by mistake costs sixty-four bytes rather than all of it. The buffer is
// sized by the smaller of what the header claims and what the file holds, since
// either can be wrong.
func readImageFile(path string) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // the file to read is the caller's to name
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	if _, err := buf.ReadFrom(io.LimitReader(f, arena.HeaderSize)); err != nil {
		return nil, err
	}
	var head arena.Header
	if head.UnmarshalBinary(buf.Bytes()) != nil {
		return buf.Bytes(), nil
	}
	testhook.At("image.header")

	claimed := int64(head.PayloadLen) //nolint:gosec // UnmarshalBinary refused any length beyond what an arena may hold
	// The buffer grows itself whenever it has less than [bytes.MinRead] free,
	// so without that much to spare the last read would double it.
	buf.Grow(int(min(claimed, max(info.Size(), 0))) + bytes.MinRead)
	if _, err := buf.ReadFrom(io.LimitReader(f, claimed)); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
