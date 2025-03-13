package memory

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/arena"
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
	// which is how every platform without a memory map reads it.
	ImageSourceHeap
	// ImageSourceMapped means the file was read through a read-only memory
	// map, which was released before the load returned.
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
// Where the platform has a memory map it reads the file through a read-only
// one, validates the image in place, and releases the map before returning.
// That saves the copy of the whole file LoadImage makes into a buffer before
// it can check a byte of it, which for a large image is the difference
// between holding the file once and holding it twice while the load runs. It
// does not make the load constant-time: every key and value is copied out of
// the image into the store, and the store's index is built from them, so a
// load costs time in proportion to the image either way. The copy is also what
// makes the map safe to release, and what makes a write to the store after
// the load a write to the store's own memory rather than to the file's.
func (s *store) LoadImageFile(ctx context.Context, path string) (ImageSource, error) {
	if err := s.check(ctx, iqkvs.OpLoadImage); err != nil {
		return ImageSourceNone, err
	}
	data, release, source, err := readImageFile(path)
	if err != nil {
		return ImageSourceNone, s.imageErr(iqkvs.OpLoadImage, fmt.Errorf("memory: reading the image file: %w", err))
	}
	defer release()
	payload, head, err := arena.ParseImage(data)
	if err != nil {
		return source, s.imageErr(iqkvs.OpLoadImage, err)
	}
	return source, s.loadPayload(payload, head)
}
