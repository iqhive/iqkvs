package main

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEveryMagicIsRecognised(t *testing.T) {
	for _, tc := range []struct {
		name string
		head []byte
		want string
	}{
		{"elf", []byte{0x7f, 'E', 'L', 'F', 2, 1, 1, 0}, "an ELF executable or object file"},
		{"macho", []byte{0xfe, 0xed, 0xfa, 0xcf, 0, 0, 0, 0}, "a 64-bit Mach-O executable"},
		{"macho-swapped", []byte{0xcf, 0xfa, 0xed, 0xfe, 0, 0, 0, 0}, "a 64-bit byte-swapped Mach-O executable"},
		{"fat", []byte{0xca, 0xfe, 0xba, 0xbe, 0, 0, 0, 2}, "a Mach-O universal binary"},
		{"archive", []byte("!<arch>\n"), "a static library"},
		{"wasm", []byte{0x00, 0x61, 0x73, 0x6d, 1, 0, 0, 0}, "a WebAssembly module"},
	} {
		if got := classify(tc.head); got != tc.want {
			t.Errorf("%s: classify = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestOrdinaryContentIsNotABinary(t *testing.T) {
	for _, head := range []string{
		"package main\n",
		"# iqkvs\n",
		"{\n  \"schema\": 1\n}\n",
		"",
		"\x7fEL", // a three-byte file that happens to share a prefix
	} {
		if got := classify([]byte(head)); got != "" {
			t.Errorf("classify(%q) = %q, want none", head, got)
		}
	}
}

// pe builds the smallest thing that answers the question isPE asks: "MZ", the
// offset of the signature at 0x3c, and the signature where the offset says.
func pe(t *testing.T, sig string) []byte {
	t.Helper()
	b := make([]byte, peHeadBytes+len(sig))
	copy(b, dosPrefix)
	binary.LittleEndian.PutUint32(b[peOffsetAt:], uint32(peHeadBytes))
	copy(b[peHeadBytes:], sig)
	return b
}

func TestAWindowsExecutableIsRecognisedByItsSignature(t *testing.T) {
	b := pe(t, peSignatureV)
	if !isPE(b[:peHeadBytes], bytes.NewReader(b)) {
		t.Error("a file with MZ and the PE signature at the offset its header names was not recognised")
	}
}

func TestTextBeginningWithMZIsNotAWindowsExecutable(t *testing.T) {
	// The prefix alone is two bytes, which a document could open with. The
	// signature is what settles it, and this file does not have one.
	b := []byte("MZ is the prefix of a Windows executable, and also of this sentence, " +
		"which is long enough to have a byte at the offset the header keeps its offset in.")
	if isPE(b[:peHeadBytes], bytes.NewReader(b)) {
		t.Error("prose beginning with MZ was taken for an executable")
	}
	if got := classify(b); got != "" {
		t.Errorf("classify = %q, want none: the prefix alone must not decide it", got)
	}
}

func TestAShortFileIsNotAWindowsExecutable(t *testing.T) {
	b := []byte("MZ")
	if isPE(b, bytes.NewReader(b)) {
		t.Error("a two-byte file has no header to read an offset from")
	}
}

// TestNoBinaryIsTrackedInThisRepository is the gate itself, run where a
// developer meets it first. make verify runs the command over the whole tree;
// this runs the same walk during `go test ./...` so that a binary added beside
// the code is reported by the test run that the code change is checked with.
func TestNoBinaryIsTrackedInThisRepository(t *testing.T) {
	root := repoRoot(t)
	tracked, err := trackedFiles(root)
	if err != nil {
		t.Skipf("no tracked set to check: %v", err)
	}
	if len(tracked) == 0 {
		t.Fatal("git reported no tracked files, so this test would pass on an empty answer")
	}
	for _, rel := range tracked {
		kind, err := classifyFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("%s: %v", rel, err)
		}
		if kind != "" {
			t.Errorf("%s is %s and is tracked; a build artefact does not belong in the history", rel, kind)
		}
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.work")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.work above " + strings.TrimSpace(dir))
		}
		dir = parent
	}
}
