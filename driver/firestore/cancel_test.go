package firestore

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"

	"github.com/iqhive/iqkvs"
)

// A context that ends while a request is in flight still passes through
// errors.Is, as the error-classification contract requires: gRPC reports it as a Canceled or
// DeadlineExceeded status, and the driver's code-only error must not lose the
// sentinel the way it did when only a context cancelled before the call was
// recognised. Each server handler here cancels the caller's context itself and
// then holds the request open, so the cancellation lands mid-request and
// nowhere else; a write that was sent is still ambiguous.
func TestStubACancellationInFlightPassesThroughErrorsIs(t *testing.T) {
	type tc struct {
		name    string
		arm     func(s *stub, st *Store, cancel func(), release <-chan struct{})
		run     func(ctx context.Context, st *Store) error
		isWrite bool
	}
	holdStream := func(cancel func(), ctx context.Context) error {
		cancel()
		<-ctx.Done()
		return ctx.Err()
	}
	holdUnary := func(cancel func(), release <-chan struct{}) {
		cancel()
		<-release
	}
	cases := []tc{
		{name: "Get", arm: func(s *stub, _ *Store, cancel func(), _ <-chan struct{}) {
			s.batchGet = func(_ int, _ *pb.BatchGetDocumentsRequest, stream pb.Firestore_BatchGetDocumentsServer) error {
				return holdStream(cancel, stream.Context())
			}
		}, run: func(ctx context.Context, st *Store) error { _, _, err := st.Get(ctx, "k"); return err }},
		{name: "GetMany", arm: func(s *stub, _ *Store, cancel func(), _ <-chan struct{}) {
			s.batchGet = func(_ int, _ *pb.BatchGetDocumentsRequest, stream pb.Firestore_BatchGetDocumentsServer) error {
				return holdStream(cancel, stream.Context())
			}
		}, run: func(ctx context.Context, st *Store) error {
			_, err := st.GetMany(ctx, []string{"a", "b"}, nil)
			return err
		}},
		{name: "Set", isWrite: true, arm: func(s *stub, _ *Store, cancel func(), release <-chan struct{}) {
			s.commit = func(int, *pb.CommitRequest) (*pb.CommitResponse, error) {
				holdUnary(cancel, release)
				return nil, errors.New("released")
			}
		}, run: func(ctx context.Context, st *Store) error { return st.Set(ctx, "k", []byte("v")) }},
		{name: "SetMany", isWrite: true, arm: func(s *stub, _ *Store, cancel func(), release <-chan struct{}) {
			s.batchWrite = func(int, *pb.BatchWriteRequest) (*pb.BatchWriteResponse, error) {
				holdUnary(cancel, release)
				return nil, errors.New("released")
			}
		}, run: func(ctx context.Context, st *Store) error {
			return st.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}})
		}},
		{name: "Len", arm: func(s *stub, _ *Store, cancel func(), release <-chan struct{}) {
			s.aggregation = func(int, *pb.RunAggregationQueryRequest) (int64, error) {
				holdUnary(cancel, release)
				return 0, errors.New("released")
			}
		}, run: func(ctx context.Context, st *Store) error { _, err := st.Len(ctx); return err }},
		{name: "ScanBetweenPages", arm: func(s *stub, st *Store, cancel func(), _ <-chan struct{}) {
			pages := 0
			s.runQuery = func(_ int, _ *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
				pages++
				if pages > 1 {
					return holdStream(cancel, stream.Context())
				}
				doc := &pb.Document{Name: st.collection + "/" + st.keys.encode("a"), Fields: storedFields([]byte("v")), UpdateTime: stubTime}
				return stream.Send(&pb.RunQueryResponse{Document: doc, ReadTime: stubTime})
			}
		}, run: func(ctx context.Context, st *Store) error {
			n := 0
			for _, err := range st.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, BatchSize: 1}) {
				if err != nil {
					if n != 1 {
						return errors.New("the scan failed before its first page was yielded")
					}
					return err
				}
				n++
			}
			return errors.New("the scan ended without an error")
		}},
		{name: "TxnBegin", arm: func(s *stub, _ *Store, cancel func(), release <-chan struct{}) {
			s.begin = func(int) error {
				holdUnary(cancel, release)
				return errors.New("released")
			}
		}, run: func(ctx context.Context, st *Store) error {
			return st.Txn(ctx, func(iqkvs.Tx) error { return nil })
		}},
		{name: "TxnGetSwallowed", arm: func(s *stub, _ *Store, cancel func(), _ <-chan struct{}) {
			s.batchGet = func(_ int, _ *pb.BatchGetDocumentsRequest, stream pb.Firestore_BatchGetDocumentsServer) error {
				return holdStream(cancel, stream.Context())
			}
		}, run: func(ctx context.Context, st *Store) error {
			// fn ignores the failed read; the transaction still answers
			// with the context's error and commits nothing.
			return st.Txn(ctx, func(tx iqkvs.Tx) error {
				_, _, _ = tx.Get("k")
				return tx.Set("k", []byte("v"), iqkvs.WriteOptions{})
			})
		}},
		{name: "TxnCommit", isWrite: true, arm: func(s *stub, _ *Store, cancel func(), release <-chan struct{}) {
			s.commit = func(int, *pb.CommitRequest) (*pb.CommitResponse, error) {
				holdUnary(cancel, release)
				return nil, errors.New("released")
			}
		}, run: func(ctx context.Context, st *Store) error {
			return st.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set("k", []byte("v"), iqkvs.WriteOptions{}) })
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := &stub{}
			st := mustOpenStub(t, s)
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c.arm(s, st, cancel, release)
			err := c.run(ctx, st)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled in flight, %s returned %v, which does not match context.Canceled", c.name, err)
			}
			if c.isWrite && !iqkvs.IsAmbiguous(err) {
				t.Errorf("a %s cancelled after it was sent is not reported ambiguous: %v", c.name, err)
			}
			if c.name == "TxnGetSwallowed" && s.count("Commit") != 0 {
				t.Errorf("a transaction whose read was cancelled committed")
			}
		})
	}
}

// A deadline that passes while a request is in flight matches both
// context.DeadlineExceeded and iqkvs.ErrTimeout.
func TestStubADeadlineInFlightPassesThroughErrorsIs(t *testing.T) {
	s := &stub{}
	st := mustOpenStub(t, s)
	s.batchGet = func(_ int, _ *pb.BatchGetDocumentsRequest, stream pb.Firestore_BatchGetDocumentsServer) error {
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, _, err := st.Get(ctx, "k")
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, iqkvs.ErrTimeout) {
		t.Errorf("a Get whose deadline passed in flight returned %v; want it to match context.DeadlineExceeded and ErrTimeout", err)
	}
}
