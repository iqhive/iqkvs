package firestore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// TestConformance runs the suite against the emulator, with expiry judged
// against the suite's clock.
func TestConformance(t *testing.T) {
	emulator(t)
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *firestore.Config) { c.Clock = clock.Now })
	}, kvtest.WithClock(clock))
}

// TestConformanceHexKeys holds the other key encoding to the same suite.
func TestConformanceHexKeys(t *testing.T) {
	emulator(t)
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
		return open(t, func(c *firestore.Config) { c.Clock, c.KeyEncoding = clock.Now, firestore.KeyEncodingHex })
	}, kvtest.WithClock(clock))
}

// TestConformanceNested runs the suite under a prefixed store, an emulating
// store, the two composed, the fault-injecting wrapper injecting nothing, and
// the timeout wrapper. Typed nesting is run by the driver report's fourth
// item.
func TestConformanceNested(t *testing.T) {
	emulator(t)
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Prefix":           func(s iqkvs.Store) iqkvs.Store { return namespace.Prefix(s, "nested") },
		"Emulate":          func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixAndEmulate": func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(namespace.Prefix(s, "nested")) },
		"Faulty":           func(s iqkvs.Store) iqkvs.Store { return kvtest.NewFaulty(s, kvtest.FaultConfig{Seed: 1}) },
		"Timeout":          func(s iqkvs.Store) iqkvs.Store { return iqkvs.WithTimeout(s, time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			clock := kvtest.NewClock()
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store {
				return wrap(open(t, func(c *firestore.Config) { c.Clock = clock.Now }))
			}, kvtest.WithClock(clock))
		})
	}
}

// TestMappingDocumentMatchesTheStore holds MAPPING.md to a running store.
func TestMappingDocumentMatchesTheStore(t *testing.T) {
	m := kvtest.CheckMapping(t, open(t), "MAPPING.md")
	if m.Tier != kvtest.Tier2 {
		t.Errorf("the document claims %v and this driver is Tier 2", m.Tier)
	}
}

// Construction opens what exists and creates nothing: the collection a store
// is opened over is not there afterwards until something is written to it.
func TestOpenCreatesNothing(t *testing.T) {
	raw := rawClient(t)
	cfg := config(t)
	s, err := firestore.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	it := raw.ListCollectionIds(t.Context(), &pb.ListCollectionIdsRequest{
		Parent: "projects/" + project + "/databases/(default)/documents",
	})
	for {
		id, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if id == cfg.Collection {
			t.Error("Open and Ping created the collection they were asked to open")
		}
	}
}

// A document holds the value in v, the expiry in e and in w the encoding byte
// and the write nonce, and nothing else, its ID is the key's encoding, and a
// plain write clears an expiry by leaving e out.
func TestTheDocumentLayout(t *testing.T) {
	raw := rawClient(t)
	s := open(t)
	ctx := t.Context()
	read := func(key string) *pb.Document {
		t.Helper()
		name, err := s.DocumentName(key)
		if err != nil {
			t.Fatal(err)
		}
		d, err := raw.GetDocument(ctx, &pb.GetDocumentRequest{Name: name})
		if err != nil {
			t.Fatalf("reading the document natively: %v", err)
		}
		return d
	}
	if err := s.SetTTL(ctx, "\x00\xff", []byte("v"), time.Hour); err != nil {
		t.Fatal(err)
	}
	d := read("\x00\xff")
	if !strings.HasSuffix(d.GetName(), "/k-Ew") || len(d.GetFields()) != 3 ||
		string(d.GetFields()["v"].GetBytesValue()) != "v" || d.GetFields()["e"].GetTimestampValue() == nil ||
		len(d.GetFields()["w"].GetBytesValue()) != 9 || d.GetFields()["w"].GetBytesValue()[0] != 's' {
		t.Errorf("a key with an expiry is stored as a document with %d fields under an ID ending %q",
			len(d.GetFields()), d.GetName()[strings.LastIndexByte(d.GetName(), '/')+1:])
	}
	if err := s.Set(ctx, "\x00\xff", []byte("w")); err != nil {
		t.Fatal(err)
	}
	if d := read("\x00\xff"); len(d.GetFields()) != 2 || d.GetFields()["e"] != nil {
		t.Errorf("a plain write left %d fields, so the expiry was not cleared", len(d.GetFields()))
	}
	if err := s.Set(ctx, "", []byte("empty")); err != nil {
		t.Fatal(err)
	}
	if d := read(""); !strings.HasSuffix(d.GetName(), "/k") {
		t.Error("the empty key is not the document k")
	}
}

func TestScansAreOrderedAndBounded(t *testing.T) {
	emulator(t)
	for _, enc := range []firestore.KeyEncoding{firestore.KeyEncodingSortedBase64, firestore.KeyEncodingHex} {
		t.Run(string(enc), func(t *testing.T) {
			s := open(t, func(c *firestore.Config) { c.KeyEncoding = enc })
			ctx := t.Context()
			for _, k := range []string{"", "a", "b0", "b1", "b2", "b3", "c", "b\xff", "b\xff\xff", "\x00", "\xff"} {
				if err := s.Set(ctx, k, []byte(k)); err != nil {
					t.Fatal(err)
				}
			}
			collect := func(o iqkvs.ScanOptions) string {
				var got []string
				for k, err := range s.Keys(ctx, o) {
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, fmt.Sprintf("%x", k))
				}
				return strings.Join(got, ",")
			}
			hexes := func(keys ...string) string {
				out := make([]string, len(keys))
				for i, k := range keys {
					out[i] = fmt.Sprintf("%x", k)
				}
				return strings.Join(out, ",")
			}
			for name, tc := range map[string]struct {
				o    iqkvs.ScanOptions
				want string
			}{
				"all":               {iqkvs.ScanOptions{Unbounded: true}, hexes("", "\x00", "a", "b0", "b1", "b2", "b3", "b\xff", "b\xff\xff", "c", "\xff")},
				"prefix":            {iqkvs.ScanOptions{Prefix: "b", Unbounded: true}, hexes("b0", "b1", "b2", "b3", "b\xff", "b\xff\xff")},
				"prefix reverse":    {iqkvs.ScanOptions{Prefix: "b", Unbounded: true, Direction: iqkvs.Reverse}, hexes("b\xff\xff", "b\xff", "b3", "b2", "b1", "b0")},
				"prefix of 0xff":    {iqkvs.ScanOptions{Prefix: "b\xff", Unbounded: true}, hexes("b\xff", "b\xff\xff")},
				"prefix all 0xff":   {iqkvs.ScanOptions{Prefix: "\xff", Unbounded: true}, hexes("\xff")},
				"range":             {iqkvs.ScanOptions{Start: "b2", End: "c", Unbounded: true}, hexes("b2", "b3", "b\xff", "b\xff\xff")},
				"range reverse":     {iqkvs.ScanOptions{Start: "b2", End: "c", Unbounded: true, Direction: iqkvs.Reverse}, hexes("b\xff\xff", "b\xff", "b3", "b2")},
				"limit":             {iqkvs.ScanOptions{Limit: 3}, hexes("", "\x00", "a")},
				"limit reverse":     {iqkvs.ScanOptions{Limit: 2, Direction: iqkvs.Reverse}, hexes("\xff", "c")},
				"start past prefix": {iqkvs.ScanOptions{Prefix: "b", Start: "b25", Unbounded: true}, hexes("b3", "b\xff", "b\xff\xff")},
				"empty range":       {iqkvs.ScanOptions{Start: "b2", End: "b2", Unbounded: true}, ""},
			} {
				if got := collect(tc.o); got != tc.want {
					t.Errorf("%s: got %s, want %s", name, got, tc.want)
				}
			}
		})
	}
}

// A scan that runs past one page resumes after the last key it saw, in both
// directions, yields every key once, and leaves lapsed keys out without
// stopping early.
func TestScansPage(t *testing.T) {
	clock := kvtest.NewClock()
	s := open(t, func(c *firestore.Config) { c.ScanPage, c.Clock = 3, clock.Now })
	ctx := t.Context()
	var want []string
	for i := range 10 {
		k := fmt.Sprintf("k%02d", i)
		if i%3 == 1 {
			if err := s.SetTTL(ctx, k, []byte("v"), time.Second); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want = append(want, k)
		if err := s.Set(ctx, k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	clock.Advance(time.Minute)
	var got []string
	for e, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true}) {
		if err != nil {
			t.Fatal(err)
		}
		if string(e.Value) != "v" || e.Version.IsZero() {
			t.Errorf("an entry scanned with %s and version set %v", valueDiff(e.Value, []byte("v")), !e.Version.IsZero())
		}
		got = append(got, e.Key)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("paged forward scan saw %v, want %v", got, want)
	}
	got = got[:0]
	for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, k)
	}
	slices.Reverse(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("paged reverse scan saw %v, want %v", got, want)
	}
	got = got[:0]
	for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Limit: 4, BatchSize: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, k)
	}
	if len(got) != 4 {
		t.Errorf("a scan limited to four live keys over pages with lapsed ones yielded %d", len(got))
	}
}

// Every page of a scan reads at the first page's read time: a key written
// after the scan began is not seen, and a key deleted after it began still is.
func TestAScanObservesOnePointInTime(t *testing.T) {
	s := open(t, func(c *firestore.Config) { c.ScanPage = 2 })
	ctx := t.Context()
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		if err := s.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	for _, reverse := range []bool{false, true} {
		o := iqkvs.ScanOptions{Unbounded: true, Consistent: true}
		if reverse {
			o.Direction = iqkvs.Reverse
		}
		var got []string
		first := true
		for k, err := range s.Keys(ctx, o) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, k)
			if first {
				first = false
				if err := s.Set(ctx, "bb", []byte("late")); err != nil {
					t.Fatal(err)
				}
				if err := s.Set(ctx, "dd", []byte("late")); err != nil {
					t.Fatal(err)
				}
				if err := s.Delete(ctx, "c"); err != nil {
					t.Fatal(err)
				}
			}
		}
		want := "a,b,c,d,e"
		if reverse {
			want = "e,d,c,b,a"
		}
		if strings.Join(got, ",") != want {
			t.Errorf("a scan (reverse %v) during writes saw %v, want %s", reverse, got, want)
		}
		for _, k := range []string{"bb", "dd"} {
			if err := s.Delete(ctx, k); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Set(ctx, "c", []byte("c")); err != nil {
			t.Fatal(err)
		}
	}
}

// Every composed condition treats a lapsed document as absent: Create and the
// zero version overwrite it, Replace, Touch and Persist do not see it, an
// increment starts it again with the expiry it names, and a write keeping
// the expiry does not carry a lapsed one into a new value.
func TestLapsedDocumentsAreAbsent(t *testing.T) {
	clock := kvtest.NewClock()
	s := open(t, func(c *firestore.Config) { c.Clock = clock.Now })
	ctx := t.Context()
	lapse := func(keys ...string) {
		t.Helper()
		for _, k := range keys {
			if err := s.SetTTL(ctx, k, []byte("7"), time.Second); err != nil {
				t.Fatal(err)
			}
		}
		clock.Advance(2 * time.Second)
	}
	lapse("create", "replace", "zero", "incr", "keep", "touch", "persist", "swap", "cas")

	if ok, err := s.Create(ctx, "create", []byte("new"), iqkvs.WriteOptions{}); err != nil || !ok {
		t.Errorf("Create over a lapsed document returned %v, %v", ok, err)
	}
	if ok, err := s.Replace(ctx, "replace", []byte("new"), iqkvs.WriteOptions{}); err != nil || ok {
		t.Errorf("Replace of a lapsed document returned %v, %v", ok, err)
	}
	if ok, _, err := s.CompareAndSwap(ctx, "zero", iqkvs.Version{}, []byte("new"), iqkvs.WriteOptions{}); err != nil || !ok {
		t.Errorf("the zero version over a lapsed document returned %v, %v", ok, err)
	}
	if n, err := s.Increment(ctx, "incr", 5, time.Hour); err != nil || n != 5 {
		t.Errorf("an increment of a lapsed counter returned %d, %v", n, err)
	}
	if info, err := s.Expiration(ctx, "incr"); err != nil || info.State != iqkvs.ExpirationScheduled || info.Remaining < 59*time.Minute {
		t.Errorf("an increment that started a lapsed counter again left %v, %v", info, err)
	}
	if err := keep(ctx, s, "keep"); err != nil {
		t.Fatal(err)
	}
	if info, err := s.Expiration(ctx, "keep"); err != nil || info.State != iqkvs.ExpirationPersistent {
		t.Errorf("a write keeping the expiry of a lapsed document left %v, %v; want it persistent, not born lapsed", info, err)
	}
	if v, found, err := s.Get(ctx, "keep"); err != nil || !found || string(v) != "new" {
		t.Errorf("the value written keeping a lapsed expiry reads back %s, found %v, %v", valueDiff(v, []byte("new")), found, err)
	}
	if ok, err := s.Touch(ctx, "touch", time.Hour); err != nil || ok {
		t.Errorf("Touch of a lapsed document returned %v, %v", ok, err)
	}
	if ok, err := s.Persist(ctx, "persist"); err != nil || ok {
		t.Errorf("Persist of a lapsed document returned %v, %v", ok, err)
	}
	if prev, found, err := s.Swap(ctx, "swap", []byte("new"), iqkvs.WriteOptions{}); err != nil || found || prev != nil {
		t.Errorf("Swap over a lapsed document returned %d bytes, found %v, %v", len(prev), found, err)
	}
	if ok, err := s.CompareAndSwapValue(ctx, "cas", []byte("7"), []byte("new"), iqkvs.WriteOptions{}); err != nil || ok {
		t.Errorf("a value compare-and-swap on a lapsed document returned %v, %v", ok, err)
	}
	if n, err := s.Len(ctx); err != nil || n != 5 {
		t.Errorf("Len over five live keys and four lapsed ones is %d, %v", n, err)
	}
}

// keep writes "new" to key keeping its expiry, through Swap with PreserveTTL.
func keep(ctx context.Context, s *firestore.Store, key string) error {
	_, _, err := s.Swap(ctx, key, []byte("new"), iqkvs.WriteOptions{PreserveTTL: true})
	return err
}

// The zero version means "expect absent": over a missing, a lapsed and a live
// key a swap happens, happens and does not; a delete expecting absence deletes
// nothing and sends nothing.
func TestTheZeroVersionExpectsAbsence(t *testing.T) {
	f := newFaults(t)
	clock := kvtest.NewClock()
	s := f.openOver(t, func(c *firestore.Config) { c.Clock = clock.Now })
	ctx := t.Context()
	if err := s.SetTTL(ctx, "lapsed", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "live", []byte("v")); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	for key, want := range map[string]bool{"missing": true, "lapsed": true, "live": false} {
		ok, next, err := s.CompareAndSwap(ctx, key, iqkvs.Version{}, []byte("w"), iqkvs.WriteOptions{})
		if err != nil || ok != want {
			t.Errorf("the zero version over the %s key swapped %v, %v; want %v", key, ok, err, want)
		}
		if ok {
			vv, _, err := s.GetVersioned(ctx, key)
			if err != nil || !vv.Version.Equal(next) {
				t.Errorf("the version a swap over the %s key returned is not the one it left: %v", key, err)
			}
		}
	}
	before := f.total()
	if ok, err := s.CompareAndDelete(ctx, "live", iqkvs.Version{}); err != nil || ok {
		t.Errorf("a delete expecting absence of a live key returned %v, %v", ok, err)
	}
	if n := f.total() - before; n != 0 {
		t.Errorf("a delete expecting absence sent %d requests", n)
	}
}

// Firestore gives every document one commit writes the same update time, and
// a precondition naming one key's update time holds for another written in
// that commit. A version names its key, so offered for the other it matches
// nothing, and nothing is sent; one from another store is invalid.
func TestAVersionNamesItsKey(t *testing.T) {
	f := newFaults(t)
	s := f.openOver(t)
	ctx := t.Context()
	if err := s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "m1", Value: []byte("1")}, {Key: "m2", Value: []byte("2")}}); err != nil {
		t.Fatal(err)
	}
	v1, _, err := s.GetVersioned(ctx, "m1")
	if err != nil {
		t.Fatal(err)
	}
	before := f.total()
	if ok, _, err := s.CompareAndSwap(ctx, "m2", v1.Version, []byte("x"), iqkvs.WriteOptions{}); err != nil || ok {
		t.Errorf("a swap of m2 with m1's version from the same commit returned %v, %v", ok, err)
	}
	if ok, err := s.CompareAndDelete(ctx, "m2", v1.Version); err != nil || ok {
		t.Errorf("a delete of m2 with m1's version from the same commit returned %v, %v", ok, err)
	}
	if n := f.total() - before; n != 0 {
		t.Errorf("a version of another key sent %d requests", n)
	}
	if v, _, _ := s.Get(ctx, "m2"); string(v) != "2" {
		t.Error("m2 was changed by a version of m1")
	}

	other := open(t)
	if err := other.Set(ctx, "m1", []byte("1")); err != nil {
		t.Fatal(err)
	}
	foreign, _, err := other.GetVersioned(ctx, "m1")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CompareAndSwap(ctx, "m1", foreign.Version, []byte("x"), iqkvs.WriteOptions{}); !errors.Is(err, iqkvs.ErrInvalidVersion) {
		t.Errorf("a version from another collection returned %v, want ErrInvalidVersion", err)
	}
}

// Every write moves the version, a write that leaves the content as it was
// included, as the reference model's one revision per write says. Firestore
// keeps a document's update time across a write that changes nothing, which
// is why every write carries a fresh nonce: without it, two compare-and-swaps
// from one version both succeeded when the first rewrote identical content,
// which breaks a swap used as a claim or a fencing check.
func TestEveryWriteMovesTheVersion(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("same")); err != nil {
		t.Fatal(err)
	}
	before, _, err := s.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	r1, _, err := s.Revision(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "k", []byte("same")); err != nil {
		t.Fatal(err)
	}
	if ok, _, err := s.CompareAndSwap(ctx, "k", before.Version, []byte("changed"), iqkvs.WriteOptions{}); err != nil || ok {
		t.Errorf("a version read before an identical rewrite swapped (%v, %v); want (false, nil)", ok, err)
	}
	if r2, _, err := s.Revision(ctx, "k"); err != nil || r2 <= r1 {
		t.Errorf("the revision did not increase across an identical rewrite: %d then %d, %v", r1, r2, err)
	}

	// Two swaps from one version: the first rewrites identical content and
	// succeeds, which makes the version stale.
	if err := s.Set(ctx, "lock", []byte("free")); err != nil {
		t.Fatal(err)
	}
	v, _, err := s.GetVersioned(ctx, "lock")
	if err != nil {
		t.Fatal(err)
	}
	first, next, err := s.CompareAndSwap(ctx, "lock", v.Version, []byte("free"), iqkvs.WriteOptions{})
	if err != nil || !first {
		t.Fatalf("the first swap from a current version = (%v, %v)", first, err)
	}
	if bytes.Equal(next.Token, v.Version.Token) {
		t.Error("a successful swap that rewrote identical content returned the version it was given")
	}
	if second, _, err := s.CompareAndSwap(ctx, "lock", v.Version, []byte("taken"), iqkvs.WriteOptions{}); err != nil || second {
		t.Errorf("a second swap from the same version = (%v, %v); want (false, nil)", second, err)
	}
	if ok, _, err := s.CompareAndSwap(ctx, "lock", next, []byte("taken"), iqkvs.WriteOptions{}); err != nil || !ok {
		t.Errorf("a swap from the version the first swap returned = (%v, %v); want (true, nil)", ok, err)
	}

	// The writes that change only the value or only the expiry move it too.
	if err := s.SetTTL(ctx, "t", []byte("v"), time.Hour); err != nil {
		t.Fatal(err)
	}
	for name, write := range map[string]func() error{
		"Replace keeping the expiry": func() error {
			_, err := s.Replace(ctx, "t", []byte("v"), iqkvs.WriteOptions{PreserveTTL: true})
			return err
		},
		"Txn keeping the expiry": func() error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set("t", []byte("v"), iqkvs.WriteOptions{PreserveTTL: true}) })
		},
	} {
		v, _, err := s.GetVersioned(ctx, "t")
		if err != nil {
			t.Fatal(err)
		}
		if err := write(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if ok, err := s.CompareAndDelete(ctx, "t", v.Version); err != nil || ok {
			t.Errorf("after %s with identical content, the version read before it still deletes: (%v, %v)", name, ok, err)
		}
	}
}

// The value limit is exact against the emulator: the longest key with an
// expiry and a value of the published limit is accepted, and one byte more,
// written natively in the same layout, is refused by the server.
func TestTheValueLimitIsExact(t *testing.T) {
	raw := rawClient(t)
	s := open(t)
	ctx := t.Context()
	limits := s.Descriptor().Limits
	key := strings.Repeat("\xff", limits.MaxKeyBytes)
	if err := s.SetTTL(ctx, key, make([]byte, limits.MaxValueBytes), time.Hour); err != nil {
		t.Fatalf("a value of the published limit under the longest key with an expiry was refused: %v", err)
	}
	if _, err := s.Replace(ctx, key, make([]byte, limits.MaxValueBytes), iqkvs.WriteOptions{PreserveTTL: true}); err != nil {
		t.Fatalf("a value-only rewrite at the limit was refused: %v", err)
	}
	name, _ := s.DocumentName(key)
	native := func(valueLen int) error {
		_, err := raw.Commit(ctx, &pb.CommitRequest{
			Database: "projects/" + project + "/databases/(default)",
			Writes: []*pb.Write{{Operation: &pb.Write_Update{Update: &pb.Document{Name: name, Fields: map[string]*pb.Value{
				"v": {ValueType: &pb.Value_BytesValue{BytesValue: make([]byte, valueLen)}},
				"e": {ValueType: &pb.Value_TimestampValue{TimestampValue: timestamppb.New(time.Now().Add(time.Hour).Truncate(time.Microsecond))}},
				"w": {ValueType: &pb.Value_BytesValue{BytesValue: append([]byte{'s'}, make([]byte, 8)...)}},
			}}}}},
		})
		return err
	}
	if err := native(limits.MaxValueBytes); err != nil {
		t.Fatalf("the layout at the published limit, written natively, was refused: %v", err)
	}
	if err := native(limits.MaxValueBytes + 1); err == nil {
		t.Error("a document one byte over the published value limit was accepted, so the limit is not tight")
	}
}

// Len and every scan see only the key space. A document outside it is never
// counted or yielded; one inside it this driver did not write is corrupt.
func TestDocumentsThisDriverDidNotWrite(t *testing.T) {
	raw := rawClient(t)
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	put := func(id string, f map[string]*pb.Value) {
		t.Helper()
		_, err := raw.Commit(ctx, &pb.CommitRequest{
			Database: "projects/" + project + "/databases/(default)",
			Writes:   []*pb.Write{{Operation: &pb.Write_Update{Update: &pb.Document{Name: s.CollectionName() + "/" + id, Fields: f}}}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	bytesOf := func(s string) *pb.Value { return &pb.Value{ValueType: &pb.Value_BytesValue{BytesValue: []byte(s)}} }
	put("zz-outside", map[string]*pb.Value{"v": bytesOf("x")})
	put("a-outside", map[string]*pb.Value{"v": bytesOf("x")})
	if n, err := s.Len(ctx); err != nil || n != 1 {
		t.Errorf("Len with documents outside the key space is %d, %v", n, err)
	}
	if got := countKeys(t, s); got != 1 {
		t.Errorf("a scan with documents outside the key space yielded %d keys", got)
	}

	put("k!!", map[string]*pb.Value{"v": bytesOf("x")})
	var corrupt error
	for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			corrupt = err
		}
	}
	if !errors.Is(corrupt, iqkvs.ErrCorrupt) || strings.Contains(corrupt.Error(), "k!!") {
		t.Errorf("a document in the key space with an ID this driver never writes gave %v", corrupt)
	}
	if op := opError(t, corrupt); op.Kind != iqkvs.KindCorrupt {
		t.Errorf("a foreign document is %v, not corrupt", op.Kind)
	}
}

func countKeys(t *testing.T, s *firestore.Store) int {
	t.Helper()
	n := 0
	for _, err := range s.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	return n
}

// Concurrent read-modify-write transactions on one key lose no update:
// Firestore aborts the ones that conflict and the driver runs them again.
func TestTransactionsUnderContention(t *testing.T) {
	s := open(t, func(c *firestore.Config) { c.TxnAttempts = 50 })
	ctx := t.Context()
	const workers, each = 6, 4
	var wg sync.WaitGroup
	errs := make([]error, workers*each)
	for w := range workers {
		wg.Go(func() {
			for i := range each {
				errs[w*each+i] = s.Txn(ctx, func(tx iqkvs.Tx) error {
					v, _, err := tx.Get("n")
					if err != nil {
						return err
					}
					n := 0
					if len(v) > 0 {
						n, _ = strconv.Atoi(string(v))
					}
					if err := tx.Set("n", []byte(strconv.Itoa(n+1)), iqkvs.WriteOptions{}); err != nil {
						return err
					}
					got, _, err := tx.Get("n")
					if err == nil && string(got) != strconv.Itoa(n+1) {
						return fmt.Errorf("a transaction read %d bytes back from its own write, not what it wrote", len(got))
					}
					return err
				})
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Errorf("a contended transaction failed: %v", err)
		}
	}
	if v, _, err := s.Get(ctx, "n"); err != nil || string(v) != strconv.Itoa(workers*each) {
		t.Errorf("after %d increments the counter reads %s, %v", workers*each, valueDiff(v, []byte(strconv.Itoa(workers*each))), err)
	}
}

// A transaction's function failing rolls it back and returns its error
// unchanged; a nested one is refused; an aborted commit runs the function
// again; a commit that may have landed is ambiguous and does not.
func TestTransactionOutcomes(t *testing.T) {
	f := newFaults(t)
	s := f.openOver(t)
	ctx := t.Context()
	mine := errors.New("the function's own failure")
	if err := s.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("k", []byte("v"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		return mine
	}); err != mine { //nolint:errorlint // unchanged means this very value, not one wrapping it
		t.Errorf("a failing function's transaction returned %v, not the function's error", err)
	}
	if _, found, _ := s.Get(ctx, "k"); found {
		t.Error("a failed transaction's write is visible")
	}
	if f.calls(methodRollback) == 0 {
		t.Error("a failed transaction was not rolled back")
	}

	var nested error
	_ = s.Txn(ctx, func(tx iqkvs.Tx) error {
		inner := tx.(interface{ Context() context.Context }).Context()
		nested = s.Txn(inner, func(iqkvs.Tx) error { return nil })
		return nil
	})
	if !errors.Is(nested, iqkvs.ErrInvalidArgument) {
		t.Errorf("a transaction started inside another returned %v", nested)
	}

	runs := 0
	f.inject(t, codes.Aborted, methodCommit, 1)
	if err := s.Txn(ctx, func(tx iqkvs.Tx) error { runs++; return tx.Set("a", []byte("1"), iqkvs.WriteOptions{}) }); err != nil || runs != 2 {
		t.Errorf("a transaction whose first commit was aborted returned %v after %d runs, want success after 2", err, runs)
	}

	runs = 0
	f.inject(t, codes.Unavailable, methodCommit, 1)
	err := s.Txn(ctx, func(tx iqkvs.Tx) error { runs++; return tx.Set("b", []byte("1"), iqkvs.WriteOptions{}) })
	if op := opError(t, err); !op.Ambiguous || op.Retry != iqkvs.RetryUnsafe || runs != 1 {
		t.Errorf("a commit that failed as unavailable returned ambiguous %v, %v after %d runs; want ambiguous after 1", op.Ambiguous, op.Retry, runs)
	}
}

// A key named twice in a non-atomic batch is written with its last value, and
// in an atomic one too.
func TestABatchNamingAKeyTwiceKeepsTheLast(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	items := []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("1")}, {Key: "a", Value: []byte("2")}, {Key: "a", Value: []byte("3")}}
	if err := s.SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := s.Get(ctx, "a"); string(v) != "3" {
		t.Errorf("a key named three times in SetMany reads back %s", valueDiff(v, []byte("3")))
	}
	items[3].Value = []byte("4")
	if err := s.AtomicSetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := s.Get(ctx, "a"); string(v) != "4" {
		t.Errorf("a key named three times in AtomicSetMany reads back %s", valueDiff(v, []byte("4")))
	}
}

// The location and the options reach the store from a connection string.
func TestConnectionStrings(t *testing.T) {
	addr := emulator(t)
	r := dsn.NewRegistry()
	if err := firestore.Register(r); err != nil {
		t.Fatal(err)
	}
	collection := newCollection()
	st, err := r.Open(t.Context(), "firestore://"+project+"/(default)/"+collection+"?keys=hex&emulator="+addr)
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(st)
	s := st.(*firestore.Store)
	if err := s.Set(t.Context(), "k", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if name, _ := s.DocumentName("k"); name != "projects/"+project+"/databases/(default)/documents/"+collection+"/k6b" {
		t.Errorf("the connection string's store writes to a document name of %d bytes elsewhere", len(name))
	}
}

func TestClosedStoreRefusesEverything(t *testing.T) {
	s := open(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("a second Close returned %v", err)
	}
	ctx := context.Background()
	if _, _, err := s.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Get after Close returned %v", err)
	}
	if err := s.Txn(ctx, func(iqkvs.Tx) error { return nil }); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Txn after Close returned %v", err)
	}
	for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a scan after Close returned %v", err)
		}
	}
}

// A lent client is the caller's: Close leaves it working.
func TestALentClientSurvivesClose(t *testing.T) {
	c := rawClient(t)
	cfg := config(t)
	cfg.Emulator, cfg.Client = "", c
	s, err := firestore.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !clientWorks(c) {
		t.Error("closing the store closed the client it was lent")
	}
}
