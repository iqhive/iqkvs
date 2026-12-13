package cbor_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/cbor"
)

type session struct {
	User    string    `cbor:"user"`
	Expires time.Time `cbor:"expires"`
}

func TestATimeKeepsItsInstantToTheNanosecond(t *testing.T) {
	c := cbor.Codec[session]()
	for name, at := range map[string]time.Time{
		"zero":            {},
		"whole second":    time.Unix(1_800_000_000, 0),
		"nanoseconds":     time.Unix(1_800_000_000, 123_456_789),
		"one nanosecond":  time.Unix(1_800_000_000, 1),
		"another zone":    time.Date(2026, 1, 1, 3, 4, 5, 123_456_789, time.FixedZone("", 13*3600+45*60)),
		"before 1970":     time.Date(1901, 2, 3, 4, 5, 6, 789, time.UTC),
		"the first year":  time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC),
		"the last second": time.Date(9999, 12, 31, 23, 59, 59, 999_999_999, time.UTC),
	} {
		encoded, err := c.Encode(nil, session{User: "ada", Expires: at})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		got, err := c.Decode(encoded)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !got.Expires.Equal(at) {
			t.Errorf("%s: %v came back as %v", name, at, got.Expires)
		}
	}
}

func TestOneInstantIsWrittenAlikeInEveryZone(t *testing.T) {
	c := cbor.Codec[time.Time]()
	at := time.Unix(1_800_000_000, 120_000_000)
	want, err := c.Encode(nil, at.UTC())
	if err != nil {
		t.Fatal(err)
	}
	for _, zone := range []*time.Location{time.Local, time.FixedZone("east", 13*3600), time.FixedZone("west", -5*3600)} {
		got, err := c.Encode(nil, at.In(zone))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("in %v the instant is written as %x, want %x", zone, got, want)
		}
	}
}

// The bytes are spelled out because this package no longer writes them, and a
// store written by a version that did is still read.
func TestATimeStoredAsWholeSecondsStillDecodes(t *testing.T) {
	stored := append([]byte{0xa2, 0x64}, "user"...)
	stored = append(append(stored, 0x63), "ada"...)
	stored = append(append(stored, 0x67), "expires"...)
	stored = append(stored, 0x1a, 0x6b, 0x49, 0xd2, 0x00)

	got, err := cbor.Codec[session]().Decode(stored)
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Unix(0x6b49d200, 0); got.User != "ada" || !got.Expires.Equal(want) {
		t.Errorf("decoded %+v, want the time %v", got, want)
	}

	before, err := cbor.Codec[time.Time]().Decode([]byte{0x38, 0x63})
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Unix(-100, 0); !before.Equal(want) {
		t.Errorf("a time before 1970 decoded as %v, want %v", before, want)
	}
}

// TestATimeDecodeWouldRefuseIsRefusedWhenWritten: the text a time is written as
// has no form for these years, and the encoder writes one that nothing reads.
func TestATimeDecodeWouldRefuseIsRefusedWhenWritten(t *testing.T) {
	for _, at := range []time.Time{
		time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 0, 0, 0, time.FixedZone("", -2*3600)),
		time.Date(-1, 12, 31, 0, 0, 0, 0, time.UTC),
		time.Unix(1<<55, 5),
	} {
		for name, encode := range map[string]func() ([]byte, error){
			"alone":     func() ([]byte, error) { return cbor.Codec[time.Time]().Encode([]byte("kept"), at) },
			"in struct": func() ([]byte, error) { return cbor.Codec[session]().Encode([]byte("kept"), session{Expires: at}) },
			"in map": func() ([]byte, error) {
				return cbor.Codec[map[string][]*time.Time]().Encode([]byte("kept"), map[string][]*time.Time{"k": {&at}})
			},
		} {
			got, err := encode()
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("year %d %s: %v, want ErrInvalidArgument", at.UTC().Year(), name, err)
			}
			if string(got) != "kept" {
				t.Errorf("year %d %s: the caller got back %d bytes", at.UTC().Year(), name, len(got))
			}
		}
	}
}

// A string may look like a time no RFC 3339 text holds, and is a string.
func TestAStringThatLooksLikeAFarTimeIsWritten(t *testing.T) {
	c := cbor.Codec[session]()
	for _, text := range []string{"10000-01-01T00:00:00Z", "T", strings.Repeat("-0001-01-01T", 3)} {
		want := session{User: text, Expires: time.Unix(1_800_000_000, 1)}
		encoded, err := c.Encode(nil, want)
		if err != nil {
			t.Errorf("%q: %v", text, err)
			continue
		}
		got, err := c.Decode(encoded)
		if err != nil || got.User != text || !got.Expires.Equal(want.Expires) {
			t.Errorf("%q came back as %+v, %v", text, got, err)
		}
	}
}
