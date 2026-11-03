package firestore_test

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// raw configures a store for raw keys.
func raw(c *firestore.Config) { c.KeyEncoding = firestore.KeyEncodingRaw }

// TestConformanceRawKeys runs the suite over raw keys, plain and nested, as
// the other encodings run it. The suite's keys are any bytes and contain '/',
// which no raw key can, so it runs through hexKeys, which turns each into a
// valid raw key without changing order or prefixes. That puts the raw store's
// operations, its masked writes, the encoding byte in w and its count over the
// raw space under the suite's model, but only ever with keys and bounds of "r"
// and lowercase hexadecimal: every scan has an ASCII prefix that is a valid ID,
// so the unbounded scan from NUL, mapped and widened bounds, non-ASCII order,
// keys over 749 bytes and the raw key rules never reach the driver from here,
// and the nested variants nest the wrapper, not the raw store. Those are
// TestRawScansAgreeWithAModel's, TestRawScanBoundsAreAnyBytes's,
// TestRawScanFromAWidenedLowerBoundReadsNothingBelowIt's,
// TestRawScansAreInByteOrder's, TestRawUnusualKeysRoundTrip's,
// TestRawUnderAPrefix's, TestStubRawKeyRulesBeforeAnyRequest's,
// TestRawKeyRulesAgainstTheEmulator's and FuzzFirestoreRawKey's.
func TestConformanceRawKeys(t *testing.T) {
	emulator(t)
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Plain":            func(s iqkvs.Store) iqkvs.Store { return s },
		"Prefix":           func(s iqkvs.Store) iqkvs.Store { return namespace.Prefix(s, "nested") },
		"Emulate":          func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixAndEmulate": func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(namespace.Prefix(s, "nested")) },
		"Faulty":           func(s iqkvs.Store) iqkvs.Store { return kvtest.NewFaulty(s, kvtest.FaultConfig{Seed: 1}) },
		"Timeout":          func(s iqkvs.Store) iqkvs.Store { return iqkvs.WithTimeout(s, time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			clock := kvtest.NewClock()
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
				return wrap(newHexKeys(open(t, raw, func(c *firestore.Config) { c.Clock = clock.Now })))
			}, kvtest.WithClock(clock))
		})
	}
}

// A raw key is the document ID, with nothing added; the document holds v, e
// and w, whose first byte names the raw encoding.
func TestRawKeysAreDocumentIDs(t *testing.T) {
	rc := rawClient(t)
	s := open(t, raw)
	ctx := t.Context()
	for _, key := range []string{"user:42", "\x00", "a\x00b", " spaced ", "é", "中文", "\U0001f600", "~", "__", "...", strings.Repeat("中", 500)} {
		if err := s.SetTTL(ctx, key, []byte("v"), time.Hour); err != nil {
			t.Fatalf("a raw key of %d bytes was refused: %v", len(key), err)
		}
		name, err := s.DocumentName(key)
		if err != nil || name != s.CollectionName()+"/"+key {
			t.Fatalf("the document name of a raw key of %d bytes is not the collection and the key: %v", len(key), err)
		}
		d, err := rc.GetDocument(ctx, &pb.GetDocumentRequest{Name: name})
		if err != nil {
			t.Fatalf("reading a raw key's document natively: %v", err)
		}
		w := d.GetFields()["w"].GetBytesValue()
		if len(d.GetFields()) != 3 || string(d.GetFields()["v"].GetBytesValue()) != "v" || len(w) != 9 || w[0] != 'r' {
			t.Errorf("a raw key of %d bytes is stored as %d fields with a %d-byte w", len(key), len(d.GetFields()), len(w))
		}
		if v, found, err := s.Get(ctx, key); err != nil || !found || string(v) != "v" {
			t.Errorf("a raw key of %d bytes reads back %s, %v, %v", len(key), valueDiff(v, []byte("v")), found, err)
		}
	}
}

// Every key class the raw domain refuses is refused against the emulator too,
// before any request, as ErrInvalidKey or ErrKeyTooLarge with no key text; the
// same keys a byte inside the rules are accepted.
func TestRawKeyRulesAgainstTheEmulator(t *testing.T) {
	f := newFaults(t)
	s := f.openOver(t, raw)
	ctx := t.Context()
	before := f.total()
	for _, key := range []string{"", strings.Repeat("q", 1501), "secret\xff", "secret/path", ".", "..", "__secret__", "__id42__", "_____"} {
		for name, err := range map[string]error{
			"Set":    s.Set(ctx, key, []byte("v")),
			"Delete": s.Delete(ctx, key),
			"Get":    func() error { _, _, err := s.Get(ctx, key); return err }(),
			"Create": func() error { _, err := s.Create(ctx, key, []byte("v"), iqkvs.WriteOptions{}); return err }(),
		} {
			if !errors.Is(err, iqkvs.ErrInvalidKey) && !errors.Is(err, iqkvs.ErrKeyTooLarge) {
				t.Errorf("%s of a refused %d-byte key returned %v", name, len(key), err)
			}
			if text := strings.Trim(strings.ToValidUTF8(key, ""), "_./"); len(text) >= 3 && err != nil && strings.Contains(err.Error(), text) {
				t.Errorf("%s of a refused %d-byte key quotes it", name, len(key))
			}
		}
	}
	if n := f.total() - before; n != 0 {
		t.Errorf("the refused raw keys sent %d requests", n)
	}
	for _, key := range []string{strings.Repeat("q", 1500), "secret", "____", "__x", ".a", "a.", "a__x__", "\x01\t\n\x7f"} {
		if err := s.Set(ctx, key, []byte("v")); err != nil {
			t.Errorf("a raw key Firestore accepts, %d bytes, was refused: %v", len(key), err)
		}
	}
}

// rawOrderKeys distinguish UTF-8 byte order from UTF-16 order: NUL, control characters, ASCII, Latin-1, the private
// use area, the replacement character, U+FFFF and beyond the BMP, where UTF-16
// order would differ.
var rawOrderKeys = []string{
	"\x00", "\x01", " ", "!", "-", "0", "1", "10", "2", "9", "A", "Aa", "B", "Z", "_", "__", "a", "a\x00", "a\x00b", "aA", "a~",
	"b", "k", "kA", "z", "~", "~~", "\x7f", "\u0080", "é", "ÿ", "Ā", "中", "\ue000", "\ufffd", "\uffff", "\U00010000", "\U0001f600",
}

// Raw keys scan in their byte order, forwards and backwards, over pages and in
// ranges, which is the order Firestore keeps string IDs in.
func TestRawScansAreInByteOrder(t *testing.T) {
	s := open(t, raw, func(c *firestore.Config) { c.ScanPage = 5 })
	ctx := t.Context()
	keys := slices.Clone(rawOrderKeys)
	rand.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	for _, k := range keys {
		if err := s.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(keys)
	collect := func(o iqkvs.ScanOptions) []string {
		t.Helper()
		var got []string
		for k, err := range s.Keys(ctx, o) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, k)
		}
		return got
	}
	if got := collect(iqkvs.ScanOptions{Unbounded: true}); !slices.Equal(got, keys) {
		t.Errorf("a forward raw scan saw %d keys out of byte order: %+q", len(got), got)
	}
	reversed := slices.Clone(keys)
	slices.Reverse(reversed)
	if got := collect(iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}); !slices.Equal(got, reversed) {
		t.Errorf("a reverse raw scan saw %d keys out of byte order: %+q", len(got), got)
	}
	if n, err := s.Len(ctx); err != nil || n != int64(len(keys)) {
		t.Errorf("Len over %d raw keys is %d, %v", len(keys), n, err)
	}
	model := func(o iqkvs.ScanOptions) []string {
		var out []string
		for _, k := range keys {
			if k >= max(o.Start, o.Prefix) && strings.HasPrefix(k, o.Prefix) && (o.End == "" || k < o.End) {
				out = append(out, k)
			}
		}
		if o.Direction == iqkvs.Reverse {
			slices.Reverse(out)
		}
		return out
	}
	for _, o := range []iqkvs.ScanOptions{
		{Prefix: "a"},
		{Prefix: "a\x00"},
		{Start: "a", End: "b"},
		{Start: "\x00", End: "!"},
		{Start: "~"},
		{End: "\u0080"},
		{Start: "\ue000", End: "\U00010000"},
		{Prefix: "a", Direction: iqkvs.Reverse},
		{Start: "Z", End: "k", Direction: iqkvs.Reverse},
	} {
		o.Unbounded = true
		if got, want := collect(o), model(o); !slices.Equal(got, want) {
			t.Errorf("a raw scan of prefix %+q from %+q to %+q (reverse %v) saw %+q, want %+q",
				o.Prefix, o.Start, o.End, o.Direction == iqkvs.Reverse, got, want)
		}
	}
}

// A scan bound need not be a valid raw key. Each is mapped to the least valid
// ID at or above it, and the scan selects exactly what the bound selects in
// key order: checked against a model for bounds holding '/', invalid UTF-8,
// the dot IDs, reserved and numeric forms, and bounds longer than any key.
func TestRawScanBoundsAreAnyBytes(t *testing.T) {
	s := open(t, raw)
	ctx := t.Context()
	keys := []string{
		"a", "a.", "a0", "a0b", "a\u00c0", "b", ".", ".\x00", "..\x00", "__id5__\x00", "__", "____`", "____", "_", "zz",
		strings.Repeat("a", 1500), strings.Repeat("a", 1499) + "b", "\U0010ffff", "\U0010fffe",
	}
	// "." and ".." are not keys, and the IDs just above them are.
	keys = slices.DeleteFunc(keys, func(k string) bool { return k == "." || k == ".." })
	if err := s.AtomicSetMany(ctx, func() []iqkvs.SetItem {
		items := make([]iqkvs.SetItem, 0, len(keys))
		for _, k := range keys {
			items = append(items, iqkvs.SetItem{Key: k, Value: []byte("v")})
		}
		return items
	}()); err != nil {
		t.Fatal(err)
	}
	slices.Sort(keys)
	const random = 40
	bounds := append(make([]string, 0, 19+random),
		"", "a/", "a/b", "a\xff", "a\xc3", "\xff", ".", "..", "__id5__", "_____", "_____\xff", "__x__",
		strings.Repeat("a", 1500)+"a", strings.Repeat("a", 1501), "\U0010ffff\xff", "a\U0010ffff\xff", "/", "0", "\x00",
	)
	r := rand.New(rand.NewPCG(1, 2))
	for range random {
		b := make([]byte, 1+r.IntN(4))
		for i := range b {
			const alphabet = "a._/\xff\xc3\x00b"
			b[i] = alphabet[r.IntN(len(alphabet))]
		}
		bounds = append(bounds, string(b))
	}
	for _, start := range bounds {
		for _, end := range []string{"", "a/", "b", "\xff", "__id5__", "..", strings.Repeat("a", 1501)} {
			if end != "" && start > end {
				// The portable contract refuses a range that starts after
				// it ends, whatever the store.
				continue
			}
			for _, dir := range []iqkvs.ScanDirection{iqkvs.Forward, iqkvs.Reverse} {
				o := iqkvs.ScanOptions{Start: start, End: end, Direction: dir, Unbounded: true}
				var want []string
				for _, k := range keys {
					if k >= start && (end == "" || k < end) {
						want = append(want, k)
					}
				}
				if dir == iqkvs.Reverse {
					slices.Reverse(want)
				}
				var got []string
				for k, err := range s.Keys(ctx, o) {
					if err != nil {
						t.Fatalf("a raw scan from %+q to %+q failed: %v", start, end, err)
					}
					got = append(got, k)
				}
				if !slices.Equal(got, want) {
					t.Errorf("a raw scan from %+q to %+q (reverse %v) saw %d keys, want %d", start, end, dir == iqkvs.Reverse, len(got), len(want))
				}
			}
		}
	}
	for _, prefix := range []string{"a/", "a\xff", "__id", ".", "_____", "\xff"} {
		var want []string
		for _, k := range keys {
			if strings.HasPrefix(k, prefix) {
				want = append(want, k)
			}
		}
		var got []string
		for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Prefix: prefix, Unbounded: true}) {
			if err != nil {
				t.Fatalf("a raw scan of the prefix %+q failed: %v", prefix, err)
			}
			got = append(got, k)
		}
		if !slices.Equal(got, want) {
			t.Errorf("a raw scan of the prefix %+q saw %+q, want %+q", prefix, got, want)
		}
	}
}

// In raw mode every string ID is in the key space, and so is every document
// another program writes there. One that is not in this driver's layout, with
// no w or a w this store did not write, is corrupt to every read, ends a scan,
// is counted, and is never overwritten by a conditional write. One that keeps
// a w this store wrote but holds no value it can read is corrupt to every
// read of the value and present to the reads that do not transfer it, which
// is what it is. Blind writes update only the driver's fields and keep the
// rest; Delete removes the document. A numeric ID is outside the key space and
// never seen.
func TestRawDocumentsOtherSoftwareWrote(t *testing.T) {
	rc := rawClient(t)
	s := open(t, raw)
	ctx := t.Context()
	put := func(id string, f map[string]*pb.Value) {
		t.Helper()
		_, err := rc.Commit(ctx, &pb.CommitRequest{
			Database: "projects/" + project + "/databases/(default)",
			Writes:   []*pb.Write{{Operation: &pb.Write_Update{Update: &pb.Document{Name: s.CollectionName() + "/" + id, Fields: f}}}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	native := func(id string) *pb.Document {
		t.Helper()
		d, err := rc.GetDocument(ctx, &pb.GetDocumentRequest{Name: s.CollectionName() + "/" + id})
		if err != nil {
			t.Fatalf("reading a document natively: %v", err)
		}
		return d
	}
	unchanged := func(id string, f map[string]*pb.Value) {
		t.Helper()
		got := native(id).GetFields()
		if len(got) != len(f) {
			t.Errorf("a conditional write changed the foreign document %s: %d fields, want %d", id, len(got), len(f))
		}
		for field, v := range f {
			if !proto.Equal(got[field], v) {
				t.Errorf("a conditional write changed the field %s of the foreign document %s", field, id)
			}
		}
	}
	corrupt := func(what, id string, err error) {
		t.Helper()
		switch {
		case !errors.Is(err, iqkvs.ErrCorrupt):
			t.Errorf("%s of a foreign document (%s) returned %v, want ErrCorrupt", what, id, err)
		default:
			if strings.Contains(err.Error(), id) {
				t.Errorf("%s of a foreign document (%s) names its ID", what, id)
			}
		}
	}
	bytesOf := func(b string) *pb.Value { return &pb.Value{ValueType: &pb.Value_BytesValue{BytesValue: []byte(b)}} }
	str := &pb.Value{ValueType: &pb.Value_StringValue{StringValue: "someone else's"}}
	tagged := func(tag byte) *pb.Value { return bytesOf(string(tag) + "12345678") }
	reads := func(id string) map[string]error {
		return map[string]error{
			"Get":          func() error { _, _, err := s.Get(ctx, id); return err }(),
			"GetVersioned": func() error { _, _, err := s.GetVersioned(ctx, id); return err }(),
			"GetMany": func() error {
				res, err := s.GetMany(ctx, []string{id}, nil)
				if err == nil {
					err = res[0].Err
				}
				return err
			}(),
			"Txn":       s.Txn(ctx, func(tx iqkvs.Tx) error { _, _, err := tx.Get(id); return err }),
			"Swap":      func() error { _, _, err := s.Swap(ctx, id, []byte("mine"), iqkvs.WriteOptions{}); return err }(),
			"Increment": func() error { _, err := s.Increment(ctx, id, 1, 0); return err }(),
			"CompareAndSwapValue": func() error {
				_, err := s.CompareAndSwapValue(ctx, id, []byte("x"), []byte("mine"), iqkvs.WriteOptions{})
				return err
			}(),
			"GetAndTouch": func() error { _, _, err := s.GetAndTouch(ctx, id, time.Hour); return err }(),
		}
	}

	notOurs := map[string]map[string]*pb.Value{
		"no-w":        {"v": bytesOf("x")},
		"encoded-tag": {"v": bytesOf("x"), "w": tagged('s')},
		"untagged-w":  {"v": bytesOf("x"), "w": bytesOf("12345678")},
		"no-w-lapsed": {"v": bytesOf("x"), "e": {ValueType: &pb.Value_TimestampValue{TimestampValue: timestamppb.New(time.Unix(1, 0))}}},
	}
	for id, f := range notOurs {
		put(id, f)
		errs := reads(id)
		errs["Exists"] = func() error { _, err := s.Exists(ctx, id); return err }()
		errs["Expiration"] = func() error { _, err := s.Expiration(ctx, id); return err }()
		errs["Create"] = func() error { _, err := s.Create(ctx, id, []byte("mine"), iqkvs.WriteOptions{}); return err }()
		errs["ZeroVersion"] = func() error {
			_, _, err := s.CompareAndSwap(ctx, id, iqkvs.Version{}, []byte("mine"), iqkvs.WriteOptions{})
			return err
		}()
		errs["Replace"] = func() error { _, err := s.Replace(ctx, id, []byte("mine"), iqkvs.WriteOptions{}); return err }()
		errs["Touch"] = func() error { _, err := s.Touch(ctx, id, time.Hour); return err }()
		errs["Persist"] = func() error { _, err := s.Persist(ctx, id); return err }()
		for name, err := range errs {
			corrupt(name, id, err)
		}
		unchanged(id, f)
	}

	badValue := map[string]map[string]*pb.Value{
		"no-value": {"w": tagged('r')},
		"string-v": {"v": str, "w": tagged('r')},
	}
	for id, f := range badValue {
		put(id, f)
		for name, err := range reads(id) {
			corrupt(name, id, err)
		}
		if ok, err := s.Exists(ctx, id); err != nil || !ok {
			t.Errorf("Exists of a document with this store's w and no readable value (%s) returned %v, %v; it is there", id, ok, err)
		}
		if ok, err := s.Create(ctx, id, []byte("mine"), iqkvs.WriteOptions{}); err != nil || ok {
			t.Errorf("Create over a document with this store's w (%s) returned %v, %v; want it left alone", id, ok, err)
		}
		unchanged(id, f)
	}

	// A count cannot judge fields, so every document of the key space is
	// counted except the lapsed one, whose e this driver reads as its own
	// expiry when it counts.
	foreign := len(notOurs) + len(badValue)
	if n, err := s.Len(ctx); err != nil || n != int64(foreign-1) {
		t.Errorf("Len over %d foreign documents, one lapsed, is %d, %v", foreign, n, err)
	}
	var scanErr error
	for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		scanErr = err
	}
	if !errors.Is(scanErr, iqkvs.ErrCorrupt) {
		t.Errorf("a scan reaching foreign documents ended with %v, want ErrCorrupt", scanErr)
	}

	// A blind write is the caller writing the key: it lands, updating only
	// v, e and w, and keeps another program's fields; Delete removes the
	// whole document.
	put("shared", map[string]*pb.Value{"v": bytesOf("theirs"), "w": tagged('r'), "owner": str})
	if v, found, err := s.Get(ctx, "shared"); err != nil || !found || string(v) != "theirs" {
		t.Fatalf("a document in the layout with another program's field reads back %s, %v, %v", valueDiff(v, []byte("theirs")), found, err)
	}
	ops := map[string]func() error{
		"Set":     func() error { return s.Set(ctx, "shared", []byte("mine")) },
		"SetTTL":  func() error { return s.SetTTL(ctx, "shared", []byte("mine"), time.Hour) },
		"Persist": func() error { _, err := s.Persist(ctx, "shared"); return err },
		"Touch":   func() error { _, err := s.Touch(ctx, "shared", time.Hour); return err },
		"Increment": func() error {
			_ = s.Set(ctx, "shared", []byte("1"))
			_, err := s.Increment(ctx, "shared", 1, 0)
			return err
		},
		"CompareAndSwap": func() error {
			vv, _, err := s.GetVersioned(ctx, "shared")
			if err == nil {
				_, _, err = s.CompareAndSwap(ctx, "shared", vv.Version, []byte("mine"), iqkvs.WriteOptions{})
			}
			return err
		},
		"AtomicSetMany": func() error { return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "shared", Value: []byte("mine")}}) },
		"SetMany":       func() error { return s.SetMany(ctx, []iqkvs.SetItem{{Key: "shared", Value: []byte("mine")}}) },
		"Txn": func() error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set("shared", []byte("mine"), iqkvs.WriteOptions{}) })
		},
	}
	for _, name := range slices.Sorted(func(yield func(string) bool) {
		for k := range ops {
			if !yield(k) {
				return
			}
		}
	}) {
		if err := ops[name](); err != nil {
			t.Fatalf("%s over a shared document: %v", name, err)
		}
		if d := native("shared"); d.GetFields()["owner"].GetStringValue() != "someone else's" {
			t.Errorf("%s over a shared document dropped another program's field", name)
		}
	}
	if err := s.Delete(ctx, "shared"); err != nil {
		t.Fatal(err)
	}
	if _, err := rc.GetDocument(ctx, &pb.GetDocumentRequest{Name: s.CollectionName() + "/shared"}); err == nil {
		t.Error("Delete left a shared document in place")
	}
	for _, set := range []map[string]map[string]*pb.Value{notOurs, badValue} {
		for id := range set {
			if err := s.Delete(ctx, id); err != nil {
				t.Errorf("Delete of a foreign document returned %v", err)
			}
		}
	}

	// A numeric ID orders before every string and no raw key can name it.
	put("__id5__", map[string]*pb.Value{"v": bytesOf("x"), "w": tagged('r')})
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Len(ctx); err != nil || n != 1 {
		t.Errorf("Len with a numeric ID beside one key is %d, %v", n, err)
	}
	if got := countKeys(t, s); got != 1 {
		t.Errorf("a scan with a numeric ID beside one key yielded %d keys", got)
	}
}

// One collection keeps one key encoding. A raw key and an encoded key's ID
// can be the same document, which the encoding byte in w tells apart: each
// store reads the other's document as corrupt, and Open refuses a store whose
// configuration does not match the collection's first document.
func TestRawAndEncodedStoresOnOneCollection(t *testing.T) {
	cfg := config(t)
	encoded, err := firestore.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = encoded.Close() })
	ctx := t.Context()
	// The sorted base64 encoding of "\x00" is the ID "k--".
	if err := encoded.Set(ctx, "\x00", []byte("encoded")); err != nil {
		t.Fatal(err)
	}
	rawCfg := cfg
	rawCfg.KeyEncoding = firestore.KeyEncodingRaw
	if s, err := firestore.Open(ctx, rawCfg); err == nil || !errors.Is(err, iqkvs.ErrInvalidArgument) {
		if s != nil {
			_ = s.Close()
		}
		t.Fatalf("a raw store over a collection of encoded documents opened: %v", err)
	}

	// With the raw document first, the raw store opens, and each store reads
	// the other's document as corrupt.
	if err := encoded.Delete(ctx, "\x00"); err != nil {
		t.Fatal(err)
	}
	rawStore, err := firestore.Open(ctx, rawCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawStore.Close() })
	if err := rawStore.Set(ctx, "!first", []byte("raw")); err != nil {
		t.Fatal(err)
	}
	if err := encoded.Set(ctx, "\x00", []byte("encoded")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := rawStore.Get(ctx, "k--"); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("a raw store read an encoded document as %v, want ErrCorrupt", err)
	}
	if err := rawStore.Set(ctx, "k--", []byte("raw")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := encoded.Get(ctx, "\x00"); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("an encoded store read a raw document as %v, want ErrCorrupt", err)
	}
	if s, err := firestore.Open(ctx, cfg); err == nil || !errors.Is(err, iqkvs.ErrInvalidArgument) {
		if s != nil {
			_ = s.Close()
		}
		t.Errorf("an encoded store over a collection whose first encoded-space document is raw opened: %v", err)
	}
}

// namespace.Prefix puts its prefix and separator in every key, so over raw
// keys the default ':' works, a '/' makes every key invalid, and a prefix
// beginning with "__" makes every key ending in "__" invalid, each by rule and
// without naming the key.
func TestRawUnderAPrefix(t *testing.T) {
	s := open(t, raw)
	ctx := t.Context()
	p := namespace.Prefix(s, "tenant")
	if err := p.Set(ctx, "user:42", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if name, _ := s.DocumentName("tenant:user:42"); !strings.HasSuffix(name, "/tenant:user:42") {
		t.Errorf("a prefixed raw key is stored under a name of %d bytes", len(name))
	}
	if v, found, err := p.Get(ctx, "user:42"); err != nil || !found || string(v) != "v" {
		t.Errorf("a prefixed raw key reads back %s, %v, %v", valueDiff(v, []byte("v")), found, err)
	}
	var keys []string
	for k, err := range p.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	if fmt.Sprint(keys) != "[user:42]" {
		t.Errorf("a prefixed raw scan saw %d keys", len(keys))
	}
	// A prefix that begins with "__" makes every key ending in "__" the
	// reserved form __x__, so the wrapper refuses keys the bare store
	// accepts; docs/drivers/firestore.md says so.
	if err := s.Set(ctx, "x__", []byte("v")); err != nil {
		t.Fatalf("the bare raw store refused a key ending in __: %v", err)
	}
	if err := namespace.Prefix(s, "t").Set(ctx, "x__", []byte("v")); err != nil {
		t.Errorf("a key ending in __ under a prefix that does not begin with _ was refused: %v", err)
	}
	under := namespace.Prefix(s, "__t")
	if err := under.Set(ctx, "x__", []byte("v")); !errors.Is(err, iqkvs.ErrInvalidKey) {
		t.Errorf("a key ending in __ under the prefix __t returned %v, want ErrInvalidKey", err)
	}
	if err := under.Set(ctx, "x_", []byte("v")); err != nil {
		t.Errorf("a key not ending in __ under the prefix __t was refused: %v", err)
	}
	slash := namespace.Prefix(s, "tenant", namespace.Options{Separator: "/"})
	err := slash.Set(ctx, "secret", []byte("v"))
	switch {
	case !errors.Is(err, iqkvs.ErrInvalidKey):
		t.Errorf("a raw key under a '/' separator returned %v, want ErrInvalidKey", err)
	default:
		if strings.Contains(err.Error(), "secret") {
			t.Error("the refusal of a raw key under a '/' separator quotes the key")
		}
	}
}

// A lower bound longer than any key, whose first 1500 bytes are a reserved
// ID, is sent as its longest valid prefix, so a scan from it reads no more
// than one from a short bound selecting the same keys; and a reverse walk
// from it ends at the first key below it, so the keys that share that prefix
// and sit below the bound are not read either.
func TestRawScanFromAWidenedLowerBoundReadsNothingBelowIt(t *testing.T) {
	f := newFaults(t)
	s := f.openOver(t, raw, func(c *firestore.Config) { c.ScanPage = 1 })
	ctx := t.Context()
	for i := range 30 {
		if err := s.Set(ctx, fmt.Sprintf("A%02d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	floor := "__" + strings.Repeat("a", 1496) + "_"
	long := floor + "_x" // 1501 bytes; its first 1500 are "__" ... "__"
	scan := func(start string, dir iqkvs.ScanDirection) ([]string, int) {
		t.Helper()
		before := f.calls(methodRunQuery) + f.calls(methodAggregation)
		var got []string
		for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Start: start, Direction: dir, Unbounded: true}) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, k)
		}
		return got, f.calls(methodRunQuery) + f.calls(methodAggregation) - before
	}
	for _, dir := range []iqkvs.ScanDirection{iqkvs.Forward, iqkvs.Reverse} {
		gotLong, reqLong := scan(long, dir)
		gotShort, reqShort := scan("__a", dir)
		if len(gotLong) != 0 || len(gotShort) != 0 {
			t.Fatalf("a bound above every key yielded %d and %d keys", len(gotLong), len(gotShort))
		}
		if reqLong > reqShort {
			t.Errorf("reverse %v: a scan from a widened bound above every key sent %d requests, one from a short bound %d",
				dir == iqkvs.Reverse, reqLong, reqShort)
		}
	}
	// Keys that share the floor and sit below the bound, and one above it.
	for c := '0'; c <= '9'; c++ {
		if err := s.Set(ctx, floor+string(c), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Set(ctx, "zz", []byte("v")); err != nil {
		t.Fatal(err)
	}
	got, requests := scan(long, iqkvs.Reverse)
	if !slices.Equal(got, []string{"zz"}) {
		t.Errorf("a reverse walk from a widened lower bound yielded %d keys, want the one above it", len(got))
	}
	// A page for "zz" and one for the first key below the bound, each a
	// count and a read on the offset walk; the other nine keys under the
	// floor and the thirty beneath it are never read.
	if requests > 4 {
		t.Errorf("a reverse walk from a widened lower bound sent %d requests, want at most 4", requests)
	}
	if got, _ := scan(long, iqkvs.Forward); !slices.Equal(got, []string{"zz"}) {
		t.Errorf("a forward walk from a widened lower bound yielded %d keys, want the one above it", len(got))
	}
}

// rawUnusualKeys are valid raw keys chosen to catch a server or client that
// normalises, percent-encodes, trims or reorders an ID: NFC and NFD forms,
// percent escapes, separators that are not '/', line breaks, BOM, NUL runs,
// the highest code point, and pairs that differ only by a trailing byte.
var rawUnusualKeys = []string{
	"\u00e9", "e\u0301", "%2F", "a%2Fb", "%", "a b", " ", "  ", "\\", "\r\n", "\u2028", "\ufeff", "\ufffe",
	"\x00", "\x00\x00", "a", "a\x00", "a\x00\x00", "a ", "\U0010ffff", "\U0001fffe", "#", "?", "&", "=", "+",
	"..a", "a..", "__", "___", "____", "_a__", "__a_", "\x7f", "\u0080\u00ff",
}

// Every unusual raw key round-trips through Get, GetMany, a transaction and
// every scan shape, distinct and unnormalised, and a prefix scan of each finds
// exactly the keys that begin with it.
func TestRawUnusualKeysRoundTrip(t *testing.T) {
	s := open(t, raw, func(c *firestore.Config) { c.ScanPage = 4 })
	ctx := t.Context()
	for _, k := range rawUnusualKeys {
		if err := s.Set(ctx, k, []byte(k)); err != nil {
			t.Fatalf("Set of a %d-byte key: %v", len(k), err)
		}
	}
	for _, k := range rawUnusualKeys {
		v, ok, err := s.Get(ctx, k)
		if err != nil || !ok || string(v) != k {
			t.Errorf("Get %+q: %+q %v %v", k, v, ok, err)
		}
	}
	res, err := s.GetMany(ctx, rawUnusualKeys, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range res {
		if r.Err != nil || !r.Found || string(r.Value) != rawUnusualKeys[i] {
			t.Errorf("GetMany %+q: %+q %v %v", rawUnusualKeys[i], r.Value, r.Found, r.Err)
		}
	}
	if err := s.Txn(ctx, func(tx iqkvs.Tx) error {
		for _, k := range rawUnusualKeys {
			v, ok, err := tx.Get(k)
			if err != nil || !ok || string(v) != k {
				t.Errorf("tx.Get %+q: %+q %v %v", k, v, ok, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := slices.Clone(rawUnusualKeys)
	slices.Sort(want)
	var got []string
	for e, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true}) {
		if err != nil {
			t.Fatal(err)
		}
		if string(e.Value) != e.Key {
			t.Errorf("scan entry %+q carries %+q", e.Key, e.Value)
		}
		got = append(got, e.Key)
	}
	if !slices.Equal(got, want) {
		t.Errorf("forward scan:\n got %+q\nwant %+q", got, want)
	}
	got = got[:0]
	for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, k)
	}
	rev := slices.Clone(want)
	slices.Reverse(rev)
	if !slices.Equal(got, rev) {
		t.Errorf("reverse scan:\n got %+q\nwant %+q", got, rev)
	}
	for _, p := range rawUnusualKeys {
		var pg []string
		for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Prefix: p, Unbounded: true}) {
			if err != nil {
				t.Fatal(err)
			}
			pg = append(pg, k)
		}
		var pw []string
		for _, k := range want {
			if strings.HasPrefix(k, p) {
				pw = append(pw, k)
			}
		}
		if !slices.Equal(pg, pw) {
			t.Errorf("prefix %+q: got %+q want %+q", p, pg, pw)
		}
	}
	if n, err := s.Len(ctx); err != nil || n != int64(len(want)) {
		t.Errorf("Len %d %v, want %d", n, err, len(want))
	}
}

// keys=raw parses from a connection string, in any case, and prints back; a
// misspelling is refused.
func TestRawConnectionString(t *testing.T) {
	cfg, err := firestore.ConfigFromDSN(mustParse(t, "firestore://p/(default)/c?keys=raw"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.KeyEncoding != firestore.KeyEncodingRaw {
		t.Fatalf("keys=raw parsed as %q", cfg.KeyEncoding)
	}
	if !strings.Contains(cfg.String(), "raw") {
		t.Errorf("a raw configuration renders as %s", cfg.String())
	}
	// dsn.Params.Enum is case-insensitive by design and returns the
	// canonical spelling.
	for _, spelled := range []string{"RAW", "Raw"} {
		c, err := firestore.ConfigFromDSN(mustParse(t, "firestore://p/(default)/c?keys="+spelled))
		if err != nil || c.KeyEncoding != firestore.KeyEncodingRaw {
			t.Errorf("keys=%s parsed as %q, %v", spelled, c.KeyEncoding, err)
		}
	}
	for _, bad := range []string{"raw%20", "identity"} {
		if _, err := firestore.ConfigFromDSN(mustParse(t, "firestore://p/(default)/c?keys="+bad)); err == nil {
			t.Errorf("keys=%s was accepted", bad)
		}
	}
}

// The raw store's scans agree with a model of byte order, run on the store
// itself rather than through hexKeys: the whole key space from NUL with no
// upper bound, keys of non-ASCII runes and keys between 750 and 1500 bytes,
// which the wrapper never sends, and bounds of any bytes, '/', invalid UTF-8,
// reserved forms and bounds longer than any key among them, under limits,
// batch sizes and both directions, with values.
func TestRawScansAgreeWithAModel(t *testing.T) {
	s := open(t, raw, func(c *firestore.Config) { c.ScanPage = 7 })
	ctx := t.Context()
	r := rand.New(rand.NewPCG(5, 4))
	runes := []string{"\x00", "\x01", " ", ".", "0", "A", "_", "a", "b", "~", "\x7f", "é", "ÿ", "中", "�", "\U0001f600"}
	randomKey := func() string {
		var b strings.Builder
		n := 1 + r.IntN(6)
		if r.IntN(5) == 0 {
			// A long key: 750 to 1500 bytes, beyond what hexKeys publishes.
			b.WriteString(strings.Repeat("a", 750+r.IntN(740)))
		}
		for range n {
			b.WriteString(runes[r.IntN(len(runes))])
		}
		k := b.String()
		for len(k) > 1500 {
			_, size := utf8.DecodeLastRuneInString(k)
			k = k[:len(k)-size]
		}
		return k
	}
	model := map[string]string{}
	for len(model) < 80 {
		k := randomKey()
		if k == "." || k == ".." || (len(k) >= 5 && strings.HasPrefix(k, "__") && strings.HasSuffix(k, "__")) {
			continue
		}
		model[k] = fmt.Sprintf("v%d", len(model))
	}
	items := make([]iqkvs.SetItem, 0, len(model))
	for k, v := range model {
		items = append(items, iqkvs.SetItem{Key: k, Value: []byte(v)})
	}
	if err := s.SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	keys := slices.Sorted(maps.Keys(model))
	if n, err := s.Len(ctx); err != nil || n != int64(len(keys)) {
		t.Fatalf("Len is %d, %v; want %d", n, err, len(keys))
	}
	randomBound := func() string {
		switch r.IntN(6) {
		case 0:
			return ""
		case 1:
			// A key's own prefix, so that the bound lands among keys.
			k := keys[r.IntN(len(keys))]
			return k[:r.IntN(len(k)+1)]
		case 2:
			// A bound longer than any key.
			return keys[r.IntN(len(keys))] + strings.Repeat("a", 1501)
		case 3:
			return "__" + strings.Repeat("a", 1496) + "__" + string(rune('0'+r.IntN(10)))
		}
		const alphabet = "a._/\xff\xc3\x00b~"
		b := make([]byte, 1+r.IntN(4))
		for i := range b {
			b[i] = alphabet[r.IntN(len(alphabet))]
		}
		return string(b)
	}
	for i := range 120 {
		o := iqkvs.ScanOptions{Prefix: randomBound(), Start: randomBound(), End: randomBound(), Values: r.IntN(2) == 0}
		if o.End != "" && o.Start > o.End {
			o.End = ""
		}
		if r.IntN(2) == 0 {
			o.Direction = iqkvs.Reverse
		}
		switch r.IntN(3) {
		case 0:
			o.Unbounded = true
		default:
			o.Limit = 1 + r.IntN(20)
		}
		if r.IntN(2) == 0 {
			o.BatchSize = 1 + r.IntN(5)
		}
		var want []string
		for _, k := range keys {
			if strings.HasPrefix(k, o.Prefix) && k >= o.Start && (o.End == "" || k < o.End) {
				want = append(want, k)
			}
		}
		if o.Direction == iqkvs.Reverse {
			slices.Reverse(want)
		}
		if !o.Unbounded && len(want) > o.Limit {
			want = want[:o.Limit]
		}
		var got []string
		for e, err := range s.Scan(ctx, o) {
			if err != nil {
				t.Fatalf("scan %d failed: %v", i, err)
			}
			if o.Values && string(e.Value) != model[e.Key] {
				t.Errorf("scan %d: an entry of a %d-byte key carries the wrong value", i, len(e.Key))
			}
			got = append(got, e.Key)
		}
		if !slices.Equal(got, want) {
			t.Errorf("scan %d (prefix %d bytes, start %d, end %d, reverse %v, limit %d) saw %d keys, want %d",
				i, len(o.Prefix), len(o.Start), len(o.End), o.Direction == iqkvs.Reverse, o.Limit, len(got), len(want))
		}
	}
}
