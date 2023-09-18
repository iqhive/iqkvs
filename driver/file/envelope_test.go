package file

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	for _, rec := range []record{
		{key: "", value: nil},
		{key: "k", value: []byte("v")},
		{key: "k", value: []byte{}},
		{key: strings.Repeat("k", maxKeyBytes), value: []byte("v")},
		{key: "k\x00\xff", value: []byte{0, 255, 128}, expiresAt: 1 << 40, version: ^uint64(0), birth: 7},
	} {
		buf, err := encode(rec)
		if err != nil {
			t.Fatalf("encode(%q): %v", rec.key, err)
		}
		got, err := decode(buf)
		if err != nil {
			t.Fatalf("decode(%q): %v", rec.key, err)
		}
		if got.key != rec.key || !bytes.Equal(got.value, rec.value) ||
			got.expiresAt != rec.expiresAt || got.version != rec.version || got.birth != rec.birth {
			t.Errorf("round trip of %q gave %+v", rec.key, got)
		}
	}
}

// Every kind of damage is the same answer to a caller: this file cannot be
// trusted, and the value in it is not the one that was written.
func TestDamageIsAlwaysCorrupt(t *testing.T) {
	sound, err := encode(record{key: "key", value: []byte("value"), version: 3, birth: 9})
	if err != nil {
		t.Fatal(err)
	}

	cases := map[string][]byte{
		"empty":              {},
		"truncated header":   sound[:headerSize-1],
		"truncated body":     sound[:len(sound)-1],
		"wrong magic":        replaced(sound, 0, 'X'),
		"future format":      replaced(sound, 4, 99),
		"reserved flag set":  replaced(sound, 5, 1),
		"flipped bit":        replaced(sound, len(sound)-1, sound[len(sound)-1]^0xff),
		"key length too big": replaced(sound, 7, 0xff),
		"trailing rubbish":   append(bytes.Clone(sound), 'x'),
	}
	for name, damaged := range cases {
		if _, err := decode(damaged); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s gave %v, want corrupt", name, err)
		}
	}
}

func replaced(buf []byte, at int, with byte) []byte {
	out := bytes.Clone(buf)
	out[at] = with
	return out
}

func TestOversizedRecordsAreRefused(t *testing.T) {
	_, err := encode(record{key: strings.Repeat("k", maxKeyBytes+1)})
	if !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("an oversized key gave %v", err)
	}
}

// FuzzFileEnvelope drives the decoder with arbitrary bytes.
//
// The property is that it never panics and never returns a record it has not
// verified. The lengths in the header are attacker-controlled from the
// decoder's point of view: a file on disk was written by something, and a
// truncated one is written by a crash. Slicing on an unchecked length is the
// bug this looks for.
func FuzzFileEnvelope(f *testing.F) {
	sound, err := encode(record{key: "seed", value: []byte("value"), expiresAt: 1000, version: 2, birth: 3})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(sound)
	f.Add(sound[:headerSize])
	f.Add(sound[:headerSize-1])
	f.Add([]byte{})
	f.Add([]byte("IQF1"))

	f.Fuzz(func(t *testing.T, raw []byte) {
		rec, err := decode(raw)
		if err != nil {
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("a decode failure that is not corruption: %v", err)
			}
			return
		}

		// Anything that decoded must re-encode to exactly what it came from.
		// If it does not, the decoder accepted bytes it did not account for,
		// which means it would accept a file with something hidden in it.
		again, err := encode(rec)
		if err != nil {
			t.Fatalf("a record that decoded will not encode: %v", err)
		}
		if !bytes.Equal(again, raw) {
			t.Fatalf("decode then encode changed %d bytes into %d", len(raw), len(again))
		}

		// The header-only reader must agree with the full one on the fields
		// they share, or a scan and a read would report different keys.
		key, expiresAt, version, birth, err := decodeHeaderOnly(raw)
		if err != nil {
			t.Fatalf("a file the full decoder accepted is rejected by the header reader: %v", err)
		}
		if key != rec.key || expiresAt != rec.expiresAt || version != rec.version || birth != rec.birth {
			t.Fatalf("the two readers disagree: %q/%d/%d/%d against %q/%d/%d/%d",
				key, expiresAt, version, birth, rec.key, rec.expiresAt, rec.version, rec.birth)
		}
	})
}
