package compress_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"

	"github.com/iqhive/iqkvs"
)

// checksumMarker is a checksum no honest frame here carries, stored in place
// of the one the frame's content has, so that a refusal quoting the stored
// bytes is found.
const checksumMarker = 0xc0ffee42

// TestNoRefusalQuotesTheValue holds this package to the rule that keys and
// values never appear in error text. LZ4's reader quotes the checksum a frame
// stores beside the one it computed from the content, both of which are the
// value's, and zstd's decoder quotes symbols it read. Each transform's
// refusals of damaged values must name the kind of failure without quoting
// them, still wrapping ErrCorrupt and the library's error.
func TestNoRefusalQuotesTheValue(t *testing.T) {
	marker := "c0ffee42"

	var frame bytes.Buffer
	w := lz4.NewWriter(&frame)
	if err := w.Apply(lz4.ChecksumOption(true)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(bytes.Repeat([]byte("a stored value "), 10)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	stored := frame.Bytes()
	binary.LittleEndian.PutUint32(stored[len(stored)-4:], checksumMarker)

	built := map[string][]byte{"lz4": stored}
	for _, tr := range transforms() {
		bt, err := tr.build()
		if err != nil {
			t.Fatal(err)
		}
		if tr.name != "lz4" {
			applied, err := bt.Apply(nil, bytes.Repeat([]byte("a stored value "), 10))
			if err != nil {
				t.Fatal(err)
			}
			built[tr.name] = applied
		}
		src := built[tr.name]
		refused := 0
		for i := range src {
			for _, flip := range []byte{0x01, 0x55, 0x80} {
				damaged := bytes.Clone(src)
				damaged[i] ^= flip
				if tr.name == "lz4" && i >= len(src)-4 {
					damaged = src // the stored checksum is the damage
				}
				_, err := bt.Reverse(nil, damaged)
				if err == nil {
					continue
				}
				refused++
				switch {
				case strings.Contains(err.Error(), marker):
					t.Fatalf("%s: a refusal quotes the value: %q", tr.name, err.Error())
				case !errors.Is(err, iqkvs.ErrCorrupt) && !errors.Is(err, iqkvs.ErrValueTooLarge):
					t.Fatalf("%s: a refusal is neither corrupt nor too large: %q", tr.name, err.Error())
				}
			}
		}
		if refused == 0 {
			t.Errorf("%s refused none of its damaged values", tr.name)
		}
	}
}
