package firestore

import (
	cryptorand "crypto/rand"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The document layout: one document per key, its value in a bytes field, its
// expiry in a timestamp field, absent for a persistent key, and a write nonce.
// A document written under an encoded key has no other fields; one written
// under a raw key may carry fields other software put there, which every
// write keeps. A timestamp is what a Firestore TTL policy can name, so a
// policy on e reclaims what this driver already treats as absent.
//
// The nonce field w is a byte naming the key encoding the write was made
// under, and eight random bytes every write sets anew. Firestore keeps a
// document's update time when a write leaves its content as it was, and the
// update time is what a version is; without the nonce, a compare-and-swap
// that rewrote identical content would leave the version it was given current,
// and a second swap from that version would succeed too, where the reference
// model, one revision per write, says it must fail. With it every write
// changes the document, so every write moves the update time and the version.
// The encoding byte is how a store tells its own documents from ones written
// under another encoding, which a raw key and an encoded one can both name.
const (
	fieldValue  = "v"
	fieldExpiry = "e"
	fieldNonce  = "w"
	nonceBytes  = 8
	// nonceLen is the whole of w: the encoding byte and the nonce.
	nonceLen = 1 + nonceBytes
	// untaggedNonceLen is the w the driver's first commit wrote, the nonce
	// with no encoding byte. A document carrying one reads as corrupt, and
	// Open refuses an encoded collection whose first document has one.
	untaggedNonceLen = nonceBytes
)

// The storage-size formula's constants: a document is its name, its fields
// and 32 bytes, and a name is its path segments, each one byte longer than
// its text, and 16 bytes.
const (
	documentOverhead = 32
	nameOverhead     = 16
	// valueFieldBytes is the field name "v" and its terminator.
	valueFieldBytes = len(fieldValue) + 1
	// expiryFieldBytes is the field name "e", its terminator and a timestamp.
	expiryFieldBytes = len(fieldExpiry) + 1 + 8
	// nonceFieldBytes is the field name "w", its terminator, the encoding
	// byte and the nonce.
	nonceFieldBytes = len(fieldNonce) + 1 + nonceLen
)

// nameBytes is a document name's size under the storage-size formula, for a
// document in the collection with an ID of idLen bytes.
func nameBytes(segments []string, idLen int) int {
	n := nameOverhead + idLen + 1
	for _, s := range segments {
		n += len(s) + 1
	}
	return n
}

// maxValueFor is the largest value a document with an ID of idLen bytes holds,
// with or without an expiry, which is the smaller of the field limit and what
// the document limit leaves.
func maxValueFor(segments []string, idLen int, ttl bool) int {
	room := maxDocumentBytes - documentOverhead - nameBytes(segments, idLen) - valueFieldBytes - nonceFieldBytes
	if ttl {
		room -= expiryFieldBytes
	}
	return max(0, min(maxFieldValueBytes, room))
}

// stored is a document as this driver reads it.
type stored struct {
	// exists says the document is there, lapsed or not.
	exists bool
	// value is the value field, when it was asked for.
	value []byte
	// expiry is the expiry field, zero for a persistent key.
	expiry time.Time
	// update is the document's update time, the basis of its version.
	update *timestamppb.Timestamp
}

// live reports whether the key is present at now: there, and not lapsed.
func (d stored) live(now time.Time) bool {
	return d.exists && (d.expiry.IsZero() || d.expiry.After(now))
}

// parse reads a document this driver wrote under the encoding tag names.
// needValue says the value field was asked for, so a document without one is
// not this driver's. It reports false for a document whose fields are not this
// layout's, or whose nonce names another encoding; every read asks for w, so
// every read decides this the same way.
func parse(d *pb.Document, needValue bool, tag byte) (stored, bool) {
	if w := d.GetFields()[fieldNonce].GetBytesValue(); len(w) != nonceLen || w[0] != tag {
		return stored{}, false
	}
	out := stored{exists: true, update: d.GetUpdateTime()}
	switch v, ok := d.GetFields()[fieldValue]; {
	case ok:
		b, isBytes := v.GetValueType().(*pb.Value_BytesValue)
		if !isBytes {
			return stored{}, false
		}
		out.value = b.BytesValue
		if out.value == nil {
			out.value = []byte{}
		}
	default:
		if needValue {
			return stored{}, false
		}
	}
	if e, ok := d.GetFields()[fieldExpiry]; ok {
		ts, isTime := e.GetValueType().(*pb.Value_TimestampValue)
		if !isTime || ts.TimestampValue == nil {
			return stored{}, false
		}
		out.expiry = ts.TimestampValue.AsTime()
	}
	return out, true
}

// untagged reports a document whose w is the bare eight-byte nonce the
// driver wrote before w named the key encoding.
func untagged(d *pb.Document) bool {
	return len(d.GetFields()[fieldNonce].GetBytesValue()) == untaggedNonceLen
}

// encodingTag returns the encoding byte a document's nonce carries, and false
// when its w is not one this driver writes.
func encodingTag(d *pb.Document) (byte, bool) {
	w := d.GetFields()[fieldNonce].GetBytesValue()
	if len(w) != nonceLen {
		return 0, false
	}
	switch w[0] {
	case 's', 'h', 'r':
		return w[0], true
	}
	return 0, false
}

// fields builds a document's fields for a value and an expiry, where a zero
// expiry is a persistent key and the field is left out.
func fields(value []byte, expiry time.Time) map[string]*pb.Value {
	f := map[string]*pb.Value{fieldValue: bytesValue(value)}
	if !expiry.IsZero() {
		f[fieldExpiry] = timeValue(expiry)
	}
	return f
}

// nonce is a fresh w: the encoding byte tag and eight random bytes, which
// make the write it is carried in change the document whatever else it
// changes.
func nonce(tag byte) *pb.Value {
	b := make([]byte, nonceLen)
	b[0] = tag
	_, _ = cryptorand.Read(b[1:]) // never fails: crypto/rand.Read panics rather than return an error
	return bytesValue(b)
}

func bytesValue(b []byte) *pb.Value {
	if b == nil {
		b = []byte{}
	}
	return &pb.Value{ValueType: &pb.Value_BytesValue{BytesValue: b}}
}

func timeValue(t time.Time) *pb.Value {
	return &pb.Value{ValueType: &pb.Value_TimestampValue{TimestampValue: timestamp(t)}}
}

// timestamp converts a time to the microsecond precision every timestamp
// Firestore accepts must have; it refuses nanoseconds.
func timestamp(t time.Time) *timestamppb.Timestamp {
	return timestamppb.New(t.Truncate(time.Microsecond))
}

// micros is a timestamp in Unix microseconds.
func micros(ts *timestamppb.Timestamp) int64 {
	return ts.GetSeconds()*1_000_000 + int64(ts.GetNanos())/1000
}

// expiryAfter is the expiry a write with ttl made at now carries: the moment,
// rounded up to the millisecond, so that a key never lapses before the caller
// asked. A ttl of zero is a persistent key.
func expiryAfter(now time.Time, ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	at := now.Add(ttl).Round(0)
	if r := at.Truncate(time.Millisecond); !r.Equal(at) {
		at = r.Add(time.Millisecond)
	}
	return at
}
