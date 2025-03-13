//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package memory

import (
	"errors"
	"os"
	"syscall"
)

// readImageFile maps the file read-only. The map is private and read-only, so
// nothing this process does can change the file through it, and a stray write
// into it faults rather than reaching the disk.
func readImageFile(path string) ([]byte, func(), ImageSource, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, ImageSourceNone, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, nil, ImageSourceNone, err
	}
	size := info.Size()
	if size == 0 || int64(int(size)) != size {
		// An empty file cannot be mapped and is not an image; reading it
		// gives the parser the short image it refuses by name.
		data, rerr := os.ReadFile(path)
		return data, func() {}, ImageSourceHeap, rerr
	}
	data, err := syscall.Mmap(int(f.Fd()), 0, int(size), syscall.PROT_READ, syscall.MAP_PRIVATE)
	if err != nil {
		if errors.Is(err, syscall.ENODEV) || errors.Is(err, syscall.EINVAL) {
			// A file system that cannot map, such as some FUSE mounts, is
			// read instead.
			data, rerr := os.ReadFile(path)
			return data, func() {}, ImageSourceHeap, rerr
		}
		return nil, nil, ImageSourceNone, err
	}
	return data, func() { _ = syscall.Munmap(data) }, ImageSourceMapped, nil
}
