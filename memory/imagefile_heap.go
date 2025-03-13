//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly)

package memory

import "os"

// readImageFile reads the file into memory the process owns, which is what a
// platform without a memory map does.
func readImageFile(path string) ([]byte, func(), ImageSource, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, ImageSourceNone, err
	}
	return data, func() {}, ImageSourceHeap, nil
}
