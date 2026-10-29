// Command artefactcheck fails when a compiled binary is tracked in git.
//
// Build commands can leave executables in the working directory under arbitrary
// names. Filename ignore lists cannot cover every command or renamed output,
// so rejecting executable content prevents a new filename from bypassing the
// repository's source-only rule.
//
// The tracked set comes from git rather than from a walk of the directory,
// because an untracked binary in a working tree is not a defect; committing
// one is. A tree that is not a git checkout is reported as skipped, since a
// released tarball has no index to ask.
//
// Usage:
//
//	go run ./dev/tools/cmd/artefactcheck [root]
package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// magics maps a leading byte sequence to the kind of file it introduces. The
// Mach-O entries cover both byte orders and the fat binary, and "!<arch>\n" is
// a static library, which is an archive of object files rather than an
// executable but is a build artefact by the same argument.
var magics = []struct {
	prefix []byte
	kind   string
}{
	{[]byte{0x7f, 'E', 'L', 'F'}, "an ELF executable or object file"},
	{[]byte{0xfe, 0xed, 0xfa, 0xce}, "a Mach-O executable"},
	{[]byte{0xfe, 0xed, 0xfa, 0xcf}, "a 64-bit Mach-O executable"},
	{[]byte{0xce, 0xfa, 0xed, 0xfe}, "a byte-swapped Mach-O executable"},
	{[]byte{0xcf, 0xfa, 0xed, 0xfe}, "a 64-bit byte-swapped Mach-O executable"},
	{[]byte{0xca, 0xfe, 0xba, 0xbe}, "a Mach-O universal binary"},
	{[]byte{'!', '<', 'a', 'r', 'c', 'h', '>', '\n'}, "a static library"},
	{[]byte{0x00, 0x61, 0x73, 0x6d}, "a WebAssembly module"},
}

// dosHeader is the Windows executable, which is the one format a prefix does
// not settle: "MZ" is two bytes and a text file could begin with them. The
// header carries the offset of the PE signature at 0x3c, so the question has an
// exact answer and peSignature asks it rather than guessing from the prefix.
const (
	dosPrefix    = "MZ"
	peOffsetAt   = 0x3c
	peHeadBytes  = peOffsetAt + 4
	peSignatureV = "PE\x00\x00"
)

// classify names the kind of binary head begins with, or returns the empty
// string when it begins with anything else.
func classify(head []byte) string {
	for _, m := range magics {
		if bytes.HasPrefix(head, m.prefix) {
			return m.kind
		}
	}
	return ""
}

func main() {
	root := "."
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		root = os.Args[1]
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		fatal(err)
	}

	tracked, err := trackedFiles(abs)
	if errors.Is(err, errNotACheckout) {
		fmt.Println("  skip: not a git checkout, so there is no tracked set to check")
		return
	}
	if err != nil {
		fatal(err)
	}

	var found []string
	for _, rel := range tracked {
		kind, err := classifyFile(filepath.Join(abs, rel))
		if err != nil {
			fatal(err)
		}
		if kind != "" {
			found = append(found, fmt.Sprintf("  %s is %s", rel, kind))
		}
	}

	if len(found) > 0 {
		fmt.Fprintln(os.Stderr, "artefactcheck: these tracked files are compiled binaries:")
		for _, f := range found {
			fmt.Fprintln(os.Stderr, f)
		}
		fmt.Fprintln(os.Stderr, "A compiled binary is a build artefact and does not belong in the history.")
		fmt.Fprintln(os.Stderr, "Remove it with 'git rm --cached <file>', delete it, and add its path to")
		fmt.Fprintln(os.Stderr, ".gitignore. If you built it with 'go build ./some/cmd', build it with -o into")
		fmt.Fprintln(os.Stderr, "a directory outside the tree instead, or use 'go run'.")
		os.Exit(1)
	}

	fmt.Printf("artefactcheck: %d tracked file(s), no compiled binary among them\n", len(tracked))
}

// errNotACheckout says the root has no git index to ask.
var errNotACheckout = errors.New("not a git checkout")

// trackedFiles returns every path git has under root, relative to it and with
// forward slashes. -z is used because a path may contain anything but NUL, and
// git quotes such a path in its default output rather than printing it.
func trackedFiles(root string) ([]string, error) {
	if _, err := os.Stat(filepath.Join(root, ".git")); err != nil {
		return nil, errNotACheckout
	}
	cmd := exec.Command("git", "ls-files", "-z")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return nil, fmt.Errorf("git ls-files: %s", strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, fmt.Errorf("git ls-files: %w", err)
	}
	var files []string
	for p := range strings.SplitSeq(string(out), "\x00") {
		if p != "" {
			files = append(files, p)
		}
	}
	return files, nil
}

// classifyFile reads only the head of the file. A tracked path that is not in
// the working tree is a deleted file staged for removal, and a directory is a
// submodule; neither is a binary this check can read, so both are skipped.
func classifyFile(path string) (string, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return "", nil
	}

	head := make([]byte, peHeadBytes)
	n, err := io.ReadFull(f, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	head = head[:n]

	if kind := classify(head); kind != "" {
		return kind, nil
	}
	if isPE(head, f) {
		return "a Windows executable", nil
	}
	return "", nil
}

// isPE reports whether a file beginning with head is a Windows executable. It
// follows the offset the DOS header holds at 0x3c and requires the PE
// signature to be there, so "MZ" at the start of a text file is not enough.
func isPE(head []byte, r io.ReaderAt) bool {
	if !bytes.HasPrefix(head, []byte(dosPrefix)) || len(head) < peHeadBytes {
		return false
	}
	off := int64(binary.LittleEndian.Uint32(head[peOffsetAt:]))
	sig := make([]byte, len(peSignatureV))
	if _, err := r.ReadAt(sig, off); err != nil {
		return false
	}
	return string(sig) == peSignatureV
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "artefactcheck:", err)
	os.Exit(1)
}
