package firestore

import (
	"strings"
	"testing"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The value limit follows the storage-size formula, which was confirmed byte
// for byte against the emulator and against production: for the collection kv
// and the longest sorted-base64 or raw ID with an expiry it is 1,047,001 bytes,
// which is 1,047,012 less the eleven bytes of w, its name and terminator, the
// encoding byte and the nonce, and the field limit caps it for a short name.
func TestTheValueLimitFollowsTheStorageFormula(t *testing.T) {
	if got := maxValueFor([]string{"kv"}, 1500, true); got != 1_047_001 {
		t.Errorf("the value limit for kv at a 1500-byte ID with an expiry is %d, want 1047001", got)
	}
	// A one-byte ID in a 25-byte collection with no expiry: the document
	// limit leaves more than a field holds, so the field limit decides.
	if got := maxValueFor([]string{"c"}, 1, false); got != maxFieldValueBytes {
		t.Errorf("the value limit for a short name is %d, want the field limit %d", got, maxFieldValueBytes)
	}
	// The probe's case: a 1500-byte ID in a 25-byte collection, no expiry,
	// and w.
	if got := maxValueFor([]string{strings.Repeat("c", 25)}, 1500, false); got != 1_046_988 {
		t.Errorf("the value limit at a 1500-byte ID in a 25-byte collection is %d, want 1046988", got)
	}
	if got := maxValueFor([]string{strings.Repeat("c", 1500), strings.Repeat("d", 1500), strings.Repeat("e", 1500)}, 1500, true); got <= 0 {
		t.Errorf("a long nested collection leaves %d bytes", got)
	}
}

// An expiry is rounded up to the millisecond, never down, and a ttl of zero
// is no expiry.
func TestExpiryRoundsUp(t *testing.T) {
	now := time.Unix(1000, 123_456_789)
	if got := expiryAfter(now, time.Second); !got.Equal(time.Unix(1001, 124_000_000)) {
		t.Errorf("a second after a time with nanoseconds expires at %v", got)
	}
	exact := time.Unix(1000, 5_000_000)
	if got := expiryAfter(exact, time.Millisecond); !got.Equal(time.Unix(1000, 6_000_000)) {
		t.Errorf("an expiry already on a millisecond moved to %v", got)
	}
	if !expiryAfter(now, 0).IsZero() {
		t.Error("a ttl of zero gave an expiry")
	}
	if ts := timestamp(time.Unix(1, 999_999_999)); ts.GetNanos()%1000 != 0 {
		t.Errorf("a timestamp sent to Firestore has %d nanoseconds, finer than a microsecond", ts.GetNanos())
	}
}

// A key is live while it has no expiry or its expiry is after now.
func TestLiveness(t *testing.T) {
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		d    stored
		live bool
	}{
		{stored{}, false},
		{stored{exists: true}, true},
		{stored{exists: true, expiry: now.Add(time.Nanosecond)}, true},
		{stored{exists: true, expiry: now}, false},
		{stored{exists: true, expiry: now.Add(-time.Second)}, false},
	} {
		if got := tc.d.live(now); got != tc.live {
			t.Errorf("%+v is live %v, want %v", tc.d, got, tc.live)
		}
	}
}

// A document whose fields are not this layout's, or whose nonce names another
// encoding, is not read as a value.
func TestParseRefusesAnotherLayout(t *testing.T) {
	str := &pb.Value{ValueType: &pb.Value_StringValue{StringValue: "x"}}
	w := nonce('s')
	for name, d := range map[string]*pb.Document{
		"value not bytes":        {Fields: map[string]*pb.Value{fieldValue: str, fieldNonce: w}},
		"expiry not time":        {Fields: map[string]*pb.Value{fieldValue: bytesValue(nil), fieldExpiry: str, fieldNonce: w}},
		"no value at all":        {Fields: map[string]*pb.Value{fieldNonce: w}},
		"expiry time nil":        {Fields: map[string]*pb.Value{fieldValue: bytesValue(nil), fieldExpiry: {ValueType: &pb.Value_TimestampValue{}}, fieldNonce: w}},
		"value is integer":       {Fields: map[string]*pb.Value{fieldValue: {ValueType: &pb.Value_IntegerValue{IntegerValue: 3}}, fieldNonce: w}},
		"no nonce":               {Fields: map[string]*pb.Value{fieldValue: bytesValue(nil)}},
		"an untagged nonce":      {Fields: map[string]*pb.Value{fieldValue: bytesValue(nil), fieldNonce: bytesValue(make([]byte, nonceBytes))}},
		"a nonce of a string":    {Fields: map[string]*pb.Value{fieldValue: bytesValue(nil), fieldNonce: str}},
		"another encoding's tag": {Fields: map[string]*pb.Value{fieldValue: bytesValue(nil), fieldNonce: nonce('r')}},
	} {
		if _, ok := parse(d, true, 's'); ok {
			t.Errorf("a document whose %s was read as this driver's", name)
		}
	}
	got, ok := parse(&pb.Document{Fields: map[string]*pb.Value{fieldValue: bytesValue(nil), fieldNonce: w}}, true, 's')
	if !ok || got.value == nil || len(got.value) != 0 {
		t.Errorf("an empty value read back as %v, %v; want an empty, non-nil value", got.value, ok)
	}
	// Other fields are ignored: a raw document may carry fields other
	// software put in it.
	extra := &pb.Document{Fields: map[string]*pb.Value{fieldValue: bytesValue([]byte("x")), fieldNonce: nonce('r'), "owner": str}}
	if got, ok := parse(extra, true, 'r'); !ok || string(got.value) != "x" {
		t.Errorf("a document with a field of another program's read back as %v, %v", got.value, ok)
	}
	// Without the value asked for, a document missing it is judged by its
	// nonce alone, as Exists and Expiration see it.
	if _, ok := parse(&pb.Document{Fields: map[string]*pb.Value{fieldNonce: w}}, false, 's'); !ok {
		t.Error("a masked read of a document of this layout was refused")
	}
	for _, tag := range []byte{'s', 'h', 'r'} {
		if got, ok := encodingTag(&pb.Document{Fields: map[string]*pb.Value{fieldNonce: nonce(tag)}}); !ok || got != tag {
			t.Errorf("the encoding tag %q read back as %q, %v", tag, got, ok)
		}
	}
}

// The published batch payload limit is one a worst-case commit fits in: five
// hundred writes of the longest key, carrying an expiry and a precondition,
// whose keys and values add up to exactly the published bytes, are a request
// within Firestore's ten mebibytes.
func TestTheWorstCaseBatchFitsTheRequestLimit(t *testing.T) {
	for _, enc := range []KeyEncoding{KeyEncodingSortedBase64, KeyEncodingHex, KeyEncodingRaw} {
		for _, collection := range []string{"kv", "tenants/" + strings.Repeat("a", 1400) + "/kv"} {
			cfg := Config{
				ProjectID:   strings.Repeat("p", 100),
				DatabaseID:  "abcd-efgh-ijkl-mnop-qrst-uvwx-yz01-2345-6789-abcd-efgh-ijkl-mno",
				Collection:  collection,
				KeyEncoding: enc,
			}.normalise()
			s := newStore(cfg, nil, nil, 0)
			maxKey := s.keys.maxKeyBytes()
			per := s.maxBatchBytes / maxBatchOps
			valueLen := per - maxKey
			if valueLen < 0 || valueLen > s.maxValue {
				t.Fatalf("%s %d: the published batch bytes give a value of %d per write", enc, len(collection), valueLen)
			}
			at := timestamppb.New(time.Date(9999, 12, 31, 23, 59, 59, 999_999_000, time.UTC))
			writes := make([]*pb.Write, maxBatchOps)
			payload := 0
			for i := range writes {
				key := strings.Repeat("\xff", maxKey-4) + string(rune('a'+i%26)) + string(rune('a'+i/26%26)) + "zz"
				w := s.replaceWrite(key, make([]byte, valueLen), at.AsTime(), preAt, at)
				w.UpdateMask = &pb.DocumentMask{FieldPaths: []string{fieldValue, fieldExpiry, fieldNonce}}
				writes[i] = w
				payload += len(key) + valueLen
			}
			req := s.commitRequest(writes, make([]byte, 64))
			if payload > s.maxBatchBytes {
				t.Fatalf("the worst case carries %d bytes, more than the %d published", payload, s.maxBatchBytes)
			}
			if size := proto.Size(req); size > maxRequestBytes {
				t.Errorf("%s with a %d-byte collection: a commit within the published limits is %d bytes, over the %d-byte request limit",
					enc, len(collection), size, maxRequestBytes)
			}
			if err := s.fits(0, writes, payload, nil); err != nil {
				t.Errorf("%s: a commit within the published limits is refused: %v", enc, err)
			}
		}
	}
}
