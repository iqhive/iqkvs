package envelope

import (
	"bytes"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

func TestARecordSurvivesTheRoundTrip(t *testing.T) {
	for _, r := range []Record{
		{Version: 1, Birth: 7, Value: []byte("v")},
		{Version: 1 << 40, Birth: 1<<63 + 5, Expires: true, ExpiresAt: 1_700_000_000_123, Value: []byte{}},
		// Before the epoch, which the conformance suite's clock goes to on
		// purpose, and at the epoch itself, which is a moment and not "none".
		{Version: 2, Birth: 9, Expires: true, ExpiresAt: -86_400_000, Value: []byte("x")},
		{Version: 2, Birth: 9, Expires: true, ExpiresAt: 0, Value: []byte("x")},
		{Version: 3, Birth: 1, Value: bytes.Repeat([]byte{0xff}, 4096)},
	} {
		got, err := Decode(Encode(r))
		if err != nil {
			t.Fatalf("%+v: %v", r, err)
		}
		if got.Version != r.Version || got.Birth != r.Birth || got.Expires != r.Expires || got.ExpiresAt != r.ExpiresAt ||
			!bytes.Equal(got.Value, r.Value) {
			t.Errorf("round trip changed the record: %+v became %+v", r, got)
		}
	}
}

func TestDamageIsCorruptRatherThanAValue(t *testing.T) {
	good := Encode(Record{Version: 1, Birth: 1, Value: []byte("value")})
	for name, b := range map[string][]byte{
		"empty":           {},
		"short header":    good[:HeaderSize-1],
		"wrong format":    append([]byte{0x00}, good[1:]...),
		"version zero":    Encode(Record{Version: 0, Birth: 1}),
		"unknown flag":    append([]byte{FormatV1, 0x80}, good[2:]...),
		"expiry, no flag": withoutFlag(Encode(Record{Version: 1, Birth: 1, Expires: true, ExpiresAt: 5})),
	} {
		if _, err := Decode(b); !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Errorf("%s decoded with %v, want ErrCorrupt", name, err)
		}
	}
}

func TestDecodeAliasesRatherThanCopies(t *testing.T) {
	// The contract drivers rely on: the value is the input's own bytes, so a
	// driver that forgets to copy is caught by its own tests rather than
	// protected by a copy here that costs every read.
	b := Encode(Record{Version: 1, Birth: 1, Value: []byte("abc")})
	r, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	b[HeaderSize] = 'X'
	if string(r.Value) != "Xbc" {
		t.Errorf("Decode copied the value: %q", r.Value)
	}
}

func TestATokenMatchesOnlyItsOwnLife(t *testing.T) {
	first := Record{Version: 1, Birth: 10}
	second := Record{Version: 1, Birth: 11}
	if !first.Matches(first.Token()) {
		t.Fatal("a record does not match its own token")
	}
	if second.Matches(first.Token()) {
		t.Error("a key written again after deletion matched a token from its first life")
	}
	if (Record{Version: 2, Birth: 10}).Matches(first.Token()) {
		t.Error("a later version matched an earlier token")
	}
	if first.Matches(nil) || first.Matches([]byte("short")) {
		t.Error("a token of the wrong length matched")
	}
}

func TestExpiryIsRoundedUpAndLiveIsExclusive(t *testing.T) {
	now := time.UnixMilli(1_000_000)
	at := ExpiryFor(now, time.Microsecond)
	if at != 1_000_001 {
		t.Errorf("a microsecond became %d, want the next millisecond", at)
	}
	r := Record{Version: 1, Birth: 1}.WithExpiry(at)
	if !r.Live(now) {
		t.Error("a record was dead before its expiry")
	}
	if r.Live(time.UnixMilli(at)) {
		t.Error("a record was alive at its expiry")
	}
	if !(Record{Version: 1, Birth: 1}).Live(time.UnixMilli(1 << 50)) {
		t.Error("a record with no expiry expired")
	}
	past := time.UnixMilli(-5_000)
	if !(Record{Version: 1, Birth: 1}.WithExpiry(ExpiryFor(past, time.Second))).Live(past) {
		t.Error("a record written before the epoch was dead on arrival")
	}
}

func TestTheLongestExpiryIsNotInThePast(t *testing.T) {
	now := time.UnixMilli(1_000_000)
	for _, ttl := range []time.Duration{math.MaxInt64, math.MaxInt64 - 1} {
		at := ExpiryFor(now, ttl)
		if want := now.UnixMilli() + math.MaxInt64/int64(time.Millisecond) + 1; at != want {
			t.Errorf("an expiry of %v became %d, want %d", ttl, at, want)
		}
		if !(Record{Version: 1, Birth: 1}.WithExpiry(at)).Live(now) {
			t.Errorf("a record with an expiry of %v was dead on arrival", ttl)
		}
	}
}

func TestNextCarriesTheLifeForward(t *testing.T) {
	calls := 0
	birth := func() (uint64, error) { calls++; return 42, nil }

	created, err := Next(Record{}, false, []byte("a"), false, 0, birth)
	if err != nil || created.Version != 1 || created.Birth != 42 {
		t.Fatalf("created %+v, %v", created, err)
	}
	updated, err := Next(created, true, []byte("b"), false, 0, birth)
	if err != nil || updated.Version != 2 || updated.Birth != 42 {
		t.Fatalf("updated %+v, %v", updated, err)
	}
	if calls != 1 {
		t.Errorf("a birth was spent on an update: %d calls", calls)
	}
	if _, err := Next(Record{}, false, nil, false, 0, func() (uint64, error) { return 0, nil }); err == nil {
		t.Error("a birth of zero was accepted")
	}
}

func TestAllocationFreeDecode(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; make gates runs this in a plain build")
	}
	b := Encode(Record{Version: 1, Birth: 1, Value: []byte("value")})
	if n := testing.AllocsPerRun(100, func() { _, _ = Decode(b) }); n != 0 {
		t.Errorf("Decode allocates %.0f times", n)
	}
}

// FuzzEnvelope holds Decode to never panicking and to agreeing with Encode on
// everything it accepts.
func FuzzEnvelope(f *testing.F) {
	f.Add(Encode(Record{Version: 1, Birth: 1, Value: []byte("v")}))
	f.Add(Encode(Record{Version: 9, Birth: 3, Expires: true, ExpiresAt: -12345, Value: nil}))
	f.Add([]byte{})
	f.Add([]byte{FormatV1})
	f.Fuzz(func(t *testing.T, b []byte) {
		r, err := Decode(b)
		if err != nil {
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("a refusal that is not ErrCorrupt: %v", err)
			}
			return
		}
		if !bytes.Equal(Encode(r), b) {
			t.Fatal("a record Decode accepted does not encode back to the same bytes")
		}
	})
}

// withoutFlag clears the expiry flag of an encoding that has one, leaving the
// expiry bytes behind: a record the encoder never writes.
func withoutFlag(b []byte) []byte {
	b[1] = 0
	return b
}
