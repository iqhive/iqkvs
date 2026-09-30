package firestore_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
)

// A version precondition on a document that no longer exists is refused as a
// failed precondition, so CompareAndSwap and CompareAndDelete with a stale
// version of a deleted key report (false, nil) and not an error.
func TestAStaleVersionOfADeletedKeyIsAnOutcome(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	if err := s.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	vv, ok, err := s.GetVersioned(ctx, "k")
	if err != nil || !ok {
		t.Fatalf("GetVersioned: %v %v", ok, err)
	}
	if err := s.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	swapped, _, err := s.CompareAndSwap(ctx, "k", vv.Version, []byte("b"), iqkvs.WriteOptions{})
	if err != nil || swapped {
		t.Errorf("CompareAndSwap with a stale version of a deleted key = (%v, %v), want (false, nil)", swapped, err)
	}
	deleted, err := s.CompareAndDelete(ctx, "k", vv.Version)
	if err != nil || deleted {
		t.Errorf("CompareAndDelete with a stale version of a deleted key = (%v, %v), want (false, nil)", deleted, err)
	}
}

// A cancellation that lands between two pages of a scan, so that the next
// page's request fails in flight, still satisfies errors.Is(err,
// context.Canceled), which the error-classification contract requires.
func TestACancellationBetweenScanPagesIsTheContexts(t *testing.T) {
	s := open(t)
	bg := context.Background()
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := s.Set(bg, k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	var got error
	n := 0
	for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Limit: 10, BatchSize: 1}) {
		if err != nil {
			got = err
			break
		}
		n++
		cancel() // after the first entry; the next page's request sees a cancelled context
	}
	if n != 1 || !errors.Is(got, context.Canceled) {
		t.Errorf("a scan cancelled after its first entry yielded %d entries and failed with %v; want one entry and an error wrapping context.Canceled", n, got)
	}
}

// A transaction whose context is cancelled while fn runs, so that fn's read
// fails in flight, returns the context's error: section 16, "ctx cancellation
// aborts before commit and returns ctx.Err()".
func TestACancellationInsideATxnIsTheContexts(t *testing.T) {
	s := open(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := s.Txn(ctx, func(tx iqkvs.Tx) error {
		cancel()
		_, _, err := tx.Get("k")
		return err
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("a transaction cancelled before commit returned %v, which does not wrap context.Canceled", err)
	}
}

// A deadline that expires while a read is in flight satisfies
// errors.Is(err, context.DeadlineExceeded).
func TestADeadlineDuringARequestIsTheContexts(t *testing.T) {
	addr := emulator(t)
	ctxs := make(chan struct{}, 1)
	slow := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		select {
		case <-ctxs:
			<-ctx.Done() // wait out the caller's deadline, then send
		default:
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(ownerCreds{}),
		grpc.WithChainStreamInterceptor(slow))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	s, err := firestore.Open(context.Background(), firestore.Config{
		ProjectID: project, Collection: newCollection(),
		ClientOptions: []option.ClientOption{option.WithGRPCConn(conn), option.WithoutAuthentication()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	ctxs <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _, err = s.Get(ctx, "k")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a Get whose deadline expired in flight returned %v, which does not wrap context.DeadlineExceeded", err)
	}
}

// The version CompareAndSwap returns is the key's current version, also when
// the swap rewrote identical content.
func TestASwapReturnsTheCurrentVersion(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	if err := s.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	vv, _, err := s.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	ok, next, err := s.CompareAndSwap(ctx, "k", vv.Version, []byte("a"), iqkvs.WriteOptions{})
	if err != nil || !ok {
		t.Fatalf("identical CAS: %v %v", ok, err)
	}
	cur, _, _ := s.GetVersioned(ctx, "k")
	if !bytes.Equal(cur.Version.Token, next.Token) {
		t.Errorf("the version an identical CompareAndSwap returned is not the key's current version")
	}
	ok, _, err = s.CompareAndSwap(ctx, "k", next, []byte("b"), iqkvs.WriteOptions{})
	if err != nil || !ok {
		t.Errorf("CompareAndSwap with the version the previous swap returned = (%v, %v), want (true, nil)", ok, err)
	}
}

// A delete and a re-create of identical content is a new life, and a token of
// the old life does not match it.
func TestARecreatedKeyIsANewVersion(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	if err := s.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	vv, _, _ := s.GetVersioned(ctx, "k")
	if err := s.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatal(err)
	}
	ok, _, err := s.CompareAndSwap(ctx, "k", vv.Version, []byte("b"), iqkvs.WriteOptions{})
	if err != nil || ok {
		t.Errorf("CompareAndSwap with a token of the key's previous life = (%v, %v), want (false, nil)", ok, err)
	}
}

// Adversarial keys round-trip and keep byte order through a scan, forwards and
// in reverse, under both encodings.
func TestAdversarialKeysRoundTripInOrder(t *testing.T) {
	for _, enc := range []firestore.KeyEncoding{firestore.KeyEncodingSortedBase64, firestore.KeyEncodingHex} {
		t.Run(string(enc), func(t *testing.T) {
			s := open(t, func(c *firestore.Config) { c.KeyEncoding = enc })
			ctx := context.Background()
			maxKey := s.Descriptor().Limits.MaxKeyBytes
			keys := []string{
				"", "\x00", "/", ".", "..", "__x__", "__id7__", "\xff", "\xff\xff", "a/b", "\xc3\x28",
				strings.Repeat("\xff", maxKey), strings.Repeat("a", maxKey), "a", "a\x00", "b",
			}
			for _, k := range keys {
				if err := s.Set(ctx, k, []byte(k)); err != nil {
					t.Fatalf("Set(len %d): %v", len(k), err)
				}
				v, ok, err := s.Get(ctx, k)
				if err != nil || !ok || string(v) != k {
					t.Fatalf("Get(len %d) = %v %v", len(k), ok, err)
				}
			}
			var got []string
			for e, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true, BatchSize: 3}) {
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, e.Key)
			}
			var rev []string
			for e, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse, BatchSize: 3}) {
				if err != nil {
					t.Fatal(err)
				}
				rev = append(rev, e.Key)
			}
			if len(got) != len(keys) || len(rev) != len(keys) {
				t.Fatalf("forward %d reverse %d keys, want %d", len(got), len(rev), len(keys))
			}
			for i := 1; i < len(got); i++ {
				if got[i-1] >= got[i] {
					t.Errorf("forward order broken at %d", i)
				}
				if rev[i-1] <= rev[i] {
					t.Errorf("reverse order broken at %d", i)
				}
			}
		})
	}
}
