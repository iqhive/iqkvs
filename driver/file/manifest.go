package file

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/iqhive/iqkvs"
)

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
