package firestore

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"

	"github.com/iqhive/iqkvs"
)

// rawStub opens a raw-key store over a scripted server.
func rawStub(t *testing.T, s *stub) *Store {
	t.Helper()
	return mustOpenStub(t, s, func(c *Config) { c.KeyEncoding = KeyEncodingRaw })
}

// Every key class the raw domain refuses is refused before any request, by
// every operation that takes a key and by DocumentName, with the sentinel its
// rule names, as an invalid argument that is never retried and whose text
// carries no part of the key. A refused key in a batch is refused at its
// position, and the batch's other keys are not sent either for the atomic
// ones.
func TestStubRawKeyRulesBeforeAnyRequest(t *testing.T) {
	s := &stub{}
	st := rawStub(t, s)
	ctx := t.Context()
	before := s.total()
	for _, class := range []struct {
		name string
		key  string
		want error
	}{
		{"Empty", "", iqkvs.ErrInvalidKey},
		{"TooLong", strings.Repeat("q", 1501), iqkvs.ErrKeyTooLarge},
		{"TooLongInBytesNotRunes", strings.Repeat("中", 500) + "q", iqkvs.ErrKeyTooLarge},
		{"NotUTF8", "secret\xff", errRawKeyNotUTF8},
		{"EncodedSurrogate", "secret\xed\xa0\x80", errRawKeyNotUTF8},
		{"Slash", "secret/path", errRawKeySlash},
		{"Dot", ".", errRawKeyDots},
		{"DotDot", "..", errRawKeyDots},
		{"Reserved", "__secret__", errRawKeyReserved},
		{"NumericID", "__id42__", errRawKeyReserved},
		{"FiveUnderscores", "_____", errRawKeyReserved},
	} {
		t.Run(class.name, func(t *testing.T) {
			key := class.key
			for name, run := range map[string]func() error{
				"Get":         func() error { _, _, err := st.Get(ctx, key); return err },
				"Append":      func() error { _, _, err := st.Append(ctx, key, nil); return err },
				"Exists":      func() error { _, err := st.Exists(ctx, key); return err },
				"Set":         func() error { return st.Set(ctx, key, []byte("v")) },
				"SetTTL":      func() error { return st.SetTTL(ctx, key, []byte("v"), time.Minute) },
				"Delete":      func() error { return st.Delete(ctx, key) },
				"Create":      func() error { _, err := st.Create(ctx, key, []byte("v"), iqkvs.WriteOptions{}); return err },
				"Replace":     func() error { _, err := st.Replace(ctx, key, []byte("v"), iqkvs.WriteOptions{}); return err },
				"Increment":   func() error { _, err := st.Increment(ctx, key, 1, 0); return err },
				"Swap":        func() error { _, _, err := st.Swap(ctx, key, []byte("v"), iqkvs.WriteOptions{}); return err },
				"Touch":       func() error { _, err := st.Touch(ctx, key, time.Minute); return err },
				"Persist":     func() error { _, err := st.Persist(ctx, key); return err },
				"Expiration":  func() error { _, err := st.Expiration(ctx, key); return err },
				"GetAndTouch": func() error { _, _, err := st.GetAndTouch(ctx, key, time.Minute); return err },
				"Revision":    func() error { _, _, err := st.Revision(ctx, key); return err },
				"GetVersioned": func() error {
					_, _, err := st.GetVersioned(ctx, key)
					return err
				},
				"CompareAndSwap": func() error {
					_, _, err := st.CompareAndSwap(ctx, key, iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
					return err
				},
				"CompareAndDelete": func() error { _, err := st.CompareAndDelete(ctx, key, iqkvs.Version{}); return err },
				"CompareAndSwapValue": func() error {
					_, err := st.CompareAndSwapValue(ctx, key, []byte("v"), []byte("w"), iqkvs.WriteOptions{})
					return err
				},
				"GetMany": func() error {
					res, err := st.GetMany(ctx, []string{key}, nil)
					if err == nil && len(res) == 1 {
						err = res[0].Err
					}
					return err
				},
				"SetMany": func() error {
					err := st.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("v")}})
					var be *iqkvs.BatchError
					if errors.As(err, &be) {
						return be.Err
					}
					return err
				},
				"DeleteMany": func() error {
					err := st.DeleteMany(ctx, []string{key})
					var be *iqkvs.BatchError
					if errors.As(err, &be) {
						return be.Err
					}
					return err
				},
				"AtomicSetMany": func() error {
					return st.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "fine", Value: []byte("v")}, {Key: key, Value: []byte("v")}})
				},
				"AtomicDeleteMany": func() error { return st.AtomicDeleteMany(ctx, []string{"fine", key}) },
				"TxnGet": func() error {
					return st.Txn(ctx, func(tx iqkvs.Tx) error { _, _, err := tx.Get(key); return err })
				},
				"TxnSet": func() error {
					return st.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(key, []byte("v"), iqkvs.WriteOptions{}) })
				},
				"TxnDelete": func() error {
					return st.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Delete(key) })
				},
				"DocumentName": func() error { _, err := st.DocumentName(key); return err },
			} {
				err := run()
				if !errors.Is(err, class.want) || !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("%s of a %s key returned %v, want %v", name, class.name, err, class.want)
					continue
				}
				var op *iqkvs.OpError
				if !errors.As(err, &op) || op.Kind != iqkvs.KindInvalid || op.Retry != iqkvs.RetryNever || op.Ambiguous {
					t.Errorf("%s of a %s key is %#v, want an invalid argument never retried", name, class.name, op)
				}
				if text := strings.Trim(strings.ToValidUTF8(key, ""), "_./"); len(text) >= 3 && strings.Contains(err.Error(), text) {
					t.Errorf("%s of a %s key quotes it", name, class.name)
				}
			}
		})
	}
	// A transaction begins before its function runs and is rolled back when
	// the function fails; a refused key in it is refused before any read or
	// commit. Nothing else is sent.
	if sent := s.total() - before - s.count("BeginTransaction") - s.count("Rollback"); sent != 0 {
		t.Errorf("the refused keys sent %d reads, writes or queries", sent)
	}
}

// Every raw write updates only the driver's three fields, with a mask naming
// them, so that fields another program put in the document survive; every
// write in every mode tags w with its encoding; and every read asks for w.
func TestStubRawWritesAreMaskedAndEveryWriteIsTagged(t *testing.T) {
	for enc, tag := range map[KeyEncoding]byte{KeyEncodingSortedBase64: 's', KeyEncodingHex: 'h', KeyEncodingRaw: 'r'} {
		t.Run(string(enc), func(t *testing.T) {
			s := &stub{}
			st := mustOpenStub(t, s, func(c *Config) { c.KeyEncoding = enc })
			ctx := t.Context()
			if err := st.Set(ctx, "a", []byte("v")); err != nil {
				t.Fatal(err)
			}
			if err := st.SetTTL(ctx, "b", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			if err := st.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "c", Value: []byte("v")}}); err != nil {
				t.Fatal(err)
			}
			if err := st.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set("d", []byte("v"), iqkvs.WriteOptions{}) }); err != nil {
				t.Fatal(err)
			}
			if _, err := st.Create(ctx, "e", []byte("v"), iqkvs.WriteOptions{}); err != nil {
				t.Fatal(err)
			}
			var writes []*pb.Write
			for _, m := range s.sent("Commit") {
				writes = append(writes, m.(*pb.CommitRequest).GetWrites()...)
			}
			if err := st.SetMany(ctx, []iqkvs.SetItem{{Key: "f", Value: []byte("v")}}); err != nil {
				t.Fatal(err)
			}
			for _, m := range s.sent("BatchWrite") {
				writes = append(writes, m.(*pb.BatchWriteRequest).GetWrites()...)
			}
			if len(writes) != 6 {
				t.Fatalf("%d writes were sent, want 6", len(writes))
			}
			for i, w := range writes {
				nonce := w.GetUpdate().GetFields()[fieldNonce].GetBytesValue()
				if len(nonce) != nonceLen || nonce[0] != tag {
					t.Errorf("write %d carries w of %d bytes beginning %q, want %d beginning %q", i, len(nonce), nonce, nonceLen, tag)
				}
				mask := w.GetUpdateMask().GetFieldPaths()
				switch enc {
				case KeyEncodingRaw:
					got := slices.Sorted(slices.Values(mask))
					if !slices.Equal(got, []string{fieldExpiry, fieldValue, fieldNonce}) {
						t.Errorf("raw write %d has the mask %v, want exactly v, e and w", i, mask)
					}
				default:
					if mask != nil {
						t.Errorf("encoded write %d has a mask %v, want a whole-document replace", i, mask)
					}
				}
			}

			// Every read asks for w: a point read, a masked read and a scan.
			s.requests, s.calls = nil, nil
			_, _, _ = st.Get(ctx, "a")
			_, _ = st.Exists(ctx, "a")
			for range st.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
			}
			for range st.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true}) {
			}
			for _, m := range s.sent("BatchGetDocuments") {
				if mask := m.(*pb.BatchGetDocumentsRequest).GetMask().GetFieldPaths(); !slices.Contains(mask, fieldNonce) {
					t.Errorf("a point read asks for %v, without w", mask)
				}
			}
			for _, m := range s.sent("RunQuery") {
				var fields []string
				for _, f := range m.(*pb.RunQueryRequest).GetStructuredQuery().GetSelect().GetFields() {
					fields = append(fields, f.GetFieldPath())
				}
				if !slices.Contains(fields, fieldNonce) {
					t.Errorf("a scan page asks for %v, without w", fields)
				}
			}
		})
	}
}

// The raw key space is every string ID from NUL up, with no upper bound, and
// every count and ping uses it; a mapped bound reaches the query as the
// least valid ID at or above it.
func TestStubRawKeySpaceAndBounds(t *testing.T) {
	s := &stub{}
	st := rawStub(t, s)
	ctx := t.Context()
	if _, err := st.Len(ctx); err != nil {
		t.Fatal(err)
	}
	for range st.Keys(ctx, iqkvs.ScanOptions{Start: "A/b", End: "__id5__", Unbounded: true}) {
	}
	nameFilters := func(q *pb.StructuredQuery) map[pb.StructuredQuery_FieldFilter_Operator]string {
		out := map[pb.StructuredQuery_FieldFilter_Operator]string{}
		for _, f := range q.GetWhere().GetCompositeFilter().GetFilters() {
			if ff := f.GetFieldFilter(); ff.GetField().GetFieldPath() == "__name__" {
				out[ff.GetOp()] = strings.TrimPrefix(ff.GetValue().GetReferenceValue(), st.collection+"/")
			}
		}
		return out
	}
	for _, m := range s.sent("RunAggregationQuery") {
		q := m.(*pb.RunAggregationQueryRequest).GetStructuredAggregationQuery().GetStructuredQuery()
		f := nameFilters(q)
		if lo, ok := f[pb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL]; !ok || lo != "\x00" {
			t.Errorf("a count's lower bound is %q, want NUL", lo)
		}
		if _, ok := f[pb.StructuredQuery_FieldFilter_LESS_THAN]; ok {
			t.Error("a count of the raw key space has an upper bound")
		}
	}
	queries := s.sent("RunQuery")
	last := queries[len(queries)-1].(*pb.RunQueryRequest).GetStructuredQuery()
	f := nameFilters(last)
	if f[pb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL] != "A0" || f[pb.StructuredQuery_FieldFilter_LESS_THAN] != "__id5__\x00" {
		t.Errorf("a scan from A/b to __id5__ asked for [%q, %q), want [A0, __id5__ NUL)",
			f[pb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL], f[pb.StructuredQuery_FieldFilter_LESS_THAN])
	}
}

// Open refuses a collection whose first document was written under another
// key encoding, which is what a configuration switched on a collection that
// already holds documents looks like, and opens one whose first document is
// its own or not this driver's at all.
func TestStubOpenRefusesAnotherEncoding(t *testing.T) {
	first := func(w *pb.Value) func(int, *pb.RunQueryRequest, pb.Firestore_RunQueryServer) error {
		return func(n int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
			doc := &pb.Document{Name: "projects/p/databases/(default)/documents/kv/kAB", UpdateTime: stubTime}
			if w != nil {
				doc.Fields = map[string]*pb.Value{fieldNonce: w}
			}
			return stream.Send(&pb.RunQueryResponse{ReadTime: stubTime, Document: doc})
		}
	}
	for _, tc := range []struct {
		enc     KeyEncoding
		w       *pb.Value
		refused bool
	}{
		{KeyEncodingRaw, nonce('s'), true},
		{KeyEncodingRaw, nonce('h'), true},
		{KeyEncodingSortedBase64, nonce('r'), true},
		{KeyEncodingHex, nonce('s'), true},
		{KeyEncodingRaw, nonce('r'), false},
		{KeyEncodingSortedBase64, nonce('s'), false},
		{KeyEncodingRaw, nil, false},
		{KeyEncodingRaw, bytesValue(make([]byte, nonceBytes)), false},
	} {
		st, err := openStub(t, &stub{runQuery: first(tc.w)}, func(c *Config) { c.KeyEncoding = tc.enc })
		switch {
		case tc.refused && (st != nil || !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "another key encoding")):
			t.Errorf("a %s store over a collection whose first document is tagged %v opened (%v), want it refused", tc.enc, tc.w, err)
		case !tc.refused && err != nil:
			t.Errorf("a %s store over a collection whose first document is tagged %v was refused: %v", tc.enc, tc.w, err)
		}
	}
}

// The raw descriptor offers neither binary nor empty keys, keeps the ordered
// scan and the byte order, publishes the whole 1500-byte ID as its key limit
// and the same value limit as the default encoding, and says what a raw
// collection's other documents become.
func TestStubTheRawDescriptor(t *testing.T) {
	raw := rawStub(t, &stub{}).Descriptor()
	def := mustOpenStub(t, &stub{}).Descriptor()
	if raw.Capabilities.Has(iqkvs.CapBinaryKey) || raw.Capabilities.Has(iqkvs.CapEmptyKey) {
		t.Error("the raw descriptor offers binary or empty keys")
	}
	if !def.Capabilities.Has(iqkvs.CapBinaryKey) || !def.Capabilities.Has(iqkvs.CapEmptyKey) {
		t.Error("the default descriptor lost binary or empty keys")
	}
	if !raw.Capabilities.Has(iqkvs.CapOrderedScan) || !raw.Scan.Ordered || raw.Ordering != iqkvs.Bytewise {
		t.Error("the raw descriptor does not claim the byte order Firestore keeps string IDs in")
	}
	if raw.Limits.MaxKeyBytes != 1500 || raw.Limits.MaxValueBytes != def.Limits.MaxValueBytes {
		t.Errorf("the raw limits are %d-byte keys and %d-byte values; want 1500 and the default's %d",
			raw.Limits.MaxKeyBytes, raw.Limits.MaxValueBytes, def.Limits.MaxValueBytes)
	}
	notes := strings.Join(raw.Notes, "\n")
	for _, want := range []string{"the key itself", "reported as corrupt", "one key encoding"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the raw descriptor's notes do not say %q", want)
		}
	}
}

// A raw lower bound longer than any key, whose first 1500 bytes are a
// reserved ID, is sent as its longest prefix that is a valid ID, not as the
// bottom of the key space; and a reverse walk ends at the first key below the
// bound rather than reading, and dropping, everything beneath it.
func TestStubRawWalksEndAtTheFirstKeyPastAWidenedBound(t *testing.T) {
	floor := "__" + strings.Repeat("a", 1496) + "_"
	bound := floor + "_x" // 1501 bytes; its first 1500 are "__" ... "__"
	var ids []string      // descending, as a descending query returns them
	ids = append(ids, "zz")
	for c := '9'; c >= '0'; c-- {
		ids = append(ids, floor+string(c))
	}
	for i := 29; i >= 0; i-- {
		ids = append(ids, fmt.Sprintf("A%02d", i))
	}
	s := &stub{}
	st := mustOpenStub(t, s, func(c *Config) { c.KeyEncoding = KeyEncodingRaw; c.ScanPage = 1 })
	opened := s.count("RunQuery")
	var lo string
	s.runQuery = func(_ int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
		q := req.GetStructuredQuery()
		for _, f := range q.GetWhere().GetCompositeFilter().GetFilters() {
			if ff := f.GetFieldFilter(); ff.GetOp() == pb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL {
				lo = strings.TrimPrefix(ff.GetValue().GetReferenceValue(), st.collection+"/")
			}
		}
		after := ""
		if c := q.GetStartAt(); c != nil {
			after = strings.TrimPrefix(c.GetValues()[0].GetReferenceValue(), st.collection+"/")
		}
		sent := 0
		for _, id := range ids {
			if id < lo || (after != "" && id >= after) || int32(sent) >= q.GetLimit().GetValue() {
				continue
			}
			doc := &pb.Document{Name: st.collection + "/" + id, Fields: fields([]byte("v"), time.Time{}), UpdateTime: stubTime}
			doc.Fields[fieldNonce] = nonce('r')
			if err := stream.Send(&pb.RunQueryResponse{Document: doc, ReadTime: stubTime}); err != nil {
				return err
			}
			sent++
		}
		if sent == 0 {
			return stream.Send(&pb.RunQueryResponse{ReadTime: stubTime})
		}
		return nil
	}
	var got []string
	for k, err := range st.Keys(t.Context(), iqkvs.ScanOptions{Start: bound, Direction: iqkvs.Reverse, Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, k)
	}
	if !slices.Equal(got, []string{"zz"}) {
		t.Errorf("a reverse walk from a widened lower bound yielded %d keys, want only the one above it", len(got))
	}
	if lo != floor {
		t.Errorf("the widened lower bound was sent as %d bytes, want its %d-byte valid prefix", len(lo), len(floor))
	}
	// One page for "zz" and one for the first key below the bound, which
	// ends the walk; the ten keys under the floor's prefix and the thirty
	// beneath it are never asked for.
	if n := s.count("RunQuery") - opened; n != 2 {
		t.Errorf("a reverse walk from a widened lower bound sent %d page queries, want 2", n)
	}
}

// A document written by the driver's first commit has a w of the bare
// eight-byte nonce, which this build reads as corrupt. Open over an encoded
// collection whose first document is one refuses, saying so, rather than
// open a store whose scans end at it; a raw store leaves such a document to
// its reads, as it does any other software's.
func TestStubOpenRefusesACollectionTheFirstBuildWrote(t *testing.T) {
	old := func(_ int, _ *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
		doc := &pb.Document{
			Name:       "projects/p/databases/(default)/documents/kv/kAB",
			UpdateTime: stubTime,
			Fields:     map[string]*pb.Value{fieldValue: bytesValue([]byte("v")), fieldNonce: bytesValue(make([]byte, untaggedNonceLen))},
		}
		return stream.Send(&pb.RunQueryResponse{ReadTime: stubTime, Document: doc})
	}
	for enc, refused := range map[KeyEncoding]bool{KeyEncodingSortedBase64: true, KeyEncodingHex: true, KeyEncodingRaw: false} {
		st, err := openStub(t, &stub{runQuery: old}, func(c *Config) { c.KeyEncoding = enc })
		switch {
		case refused && (st != nil || !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "earlier build")):
			t.Errorf("a %s store over a collection the first build wrote opened (%v), want it refused", enc, err)
		case !refused && err != nil:
			t.Errorf("a %s store over a collection whose first document has an untagged w was refused: %v", enc, err)
		}
	}
}
