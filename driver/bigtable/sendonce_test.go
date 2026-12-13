package bigtable_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	bt "cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/apiv2/bigtablepb"
	"cloud.google.com/go/bigtable/bttest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bigtable"
)

// lossy is a bttest server that applies a write and loses its reply: the whole
// request's, as a dropped connection does, or each row's within a bulk reply
// that arrives.
type lossy struct {
	srv    *bttest.Server
	conn   *grpc.ClientConn
	armed  atomic.Bool
	perRow atomic.Bool
	writes atomic.Int64
	// after runs between the write and the failure.
	after func()
}

// lostReplies gives the rows of a bulk reply the status given, or swallows the
// reply when the status is OK.
type lostReplies struct {
	grpc.ServerStream
	code codes.Code
}

func (s lostReplies) SendMsg(m any) error {
	res, ok := m.(*bigtablepb.MutateRowsResponse)
	if !ok || s.code == codes.OK {
		return nil
	}
	for _, e := range res.GetEntries() {
		e.Status = status.New(s.code, "injected").Proto()
	}
	return s.ServerStream.SendMsg(res)
}

func newLossy(t *testing.T) *lossy {
	t.Helper()
	l := &lossy{}
	fail := func() error {
		l.after()
		return status.Error(codes.Unavailable, "the reply was lost")
	}
	srv, err := bttest.NewServer("localhost:0",
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			if info.FullMethod != bigtablepb.Bigtable_MutateRow_FullMethodName {
				return h(ctx, req)
			}
			l.writes.Add(1)
			lose := l.armed.CompareAndSwap(true, false)
			res, err := h(ctx, req)
			if err != nil || !lose {
				return res, err
			}
			return nil, fail()
		}),
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			if info.FullMethod != bigtablepb.Bigtable_MutateRows_FullMethodName {
				return h(srv, ss)
			}
			l.writes.Add(1)
			if !l.armed.CompareAndSwap(true, false) {
				return h(srv, ss)
			}
			if l.perRow.Load() {
				defer l.after()
				return h(srv, lostReplies{ss, codes.Unavailable})
			}
			if err := h(srv, lostReplies{ss, codes.OK}); err != nil {
				return err
			}
			return fail()
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	l.srv = srv
	l.conn, err = grpc.NewClient("passthrough:///"+srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.conn.Close() })
	admin, err := bt.NewAdminClient(t.Context(), project, instance, option.WithGRPCConn(l.conn))
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.CreateTable(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	if err := admin.CreateColumnFamily(t.Context(), "t", bigtable.DefaultFamily); err != nil {
		t.Fatal(err)
	}
	return l
}

func openStore(t *testing.T, cfg bigtable.Config) *bigtable.Store {
	t.Helper()
	s, err := bigtable.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// A write that was applied and whose reply was lost is reported ambiguous and
// not sent again. Sent again, a deletion takes the key another client created in
// between, and a bulk write puts back the value another client had replaced.
func TestAnAmbiguousWriteIsNotSentAgain(t *testing.T) {
	base := bigtable.Config{Project: project, Instance: instance, Table: "t"}
	connections := map[string]func(l *lossy) bigtable.Config{
		"emulator": func(l *lossy) bigtable.Config {
			cfg := base
			cfg.Emulator = l.srv.Addr
			return cfg
		},
		"dialled by the library": func(l *lossy) bigtable.Config {
			cfg := base
			cfg.ClientOptions = []option.ClientOption{
				option.WithEndpoint(l.srv.Addr), option.WithoutAuthentication(),
				option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
			}
			return cfg
		},
		"lent": func(l *lossy) bigtable.Config {
			cfg := base
			cfg.ClientOptions = []option.ClientOption{option.WithGRPCConn(l.conn)}
			return cfg
		},
	}
	writes := map[string]struct {
		perRow bool
		run    func(context.Context, *bigtable.Store) error
	}{
		"Delete": {false, func(ctx context.Context, s *bigtable.Store) error { return s.Delete(ctx, "k") }},
		"DeleteMany": {false, func(ctx context.Context, s *bigtable.Store) error {
			return s.DeleteMany(ctx, []string{"k"})
		}},
		"DeleteMany, the row alone failing": {true, func(ctx context.Context, s *bigtable.Store) error {
			return s.DeleteMany(ctx, []string{"k"})
		}},
		"SetMany": {false, func(ctx context.Context, s *bigtable.Store) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("mine")}})
		}},
	}
	for how, config := range connections {
		for name, w := range writes {
			t.Run(how+"/"+name, func(t *testing.T) {
				l := newLossy(t)
				other := openStore(t, config(l))
				s := openStore(t, config(l))
				ctx := t.Context()
				if err := s.Set(ctx, "k", []byte("old")); err != nil {
					t.Fatal(err)
				}
				// Conditional writes are neither counted nor lost, so the other
				// client's write leaves the count alone.
				l.after = func() {
					var err error
					if _, found, _ := other.Get(context.Background(), "k"); found {
						_, err = other.Replace(context.Background(), "k", []byte("theirs"), iqkvs.WriteOptions{})
					} else {
						_, err = other.Create(context.Background(), "k", []byte("theirs"), iqkvs.WriteOptions{})
					}
					if err != nil {
						t.Errorf("the other client's write: %v", err)
					}
				}
				l.writes.Store(0)
				l.perRow.Store(w.perRow)
				l.armed.Store(true)

				err := w.run(ctx, s)
				if l.armed.Load() {
					t.Fatal("no write reached the server, so nothing was tested")
				}
				if n := l.writes.Load(); n != 1 {
					t.Errorf("the write was sent %d times", n)
				}
				var be *iqkvs.BatchError
				if errors.As(err, &be) {
					err = be.Err
				}
				op := opError(t, err)
				if !op.Ambiguous || op.Retry != iqkvs.RetryUnsafe || op.Kind != iqkvs.KindNotAvailable {
					t.Errorf("a lost reply is classified %v, %v, ambiguous %v", op.Kind, op.Retry, op.Ambiguous)
				}
				if v, found, err := other.Get(ctx, "k"); err != nil || !found || string(v) != "theirs" {
					t.Errorf("the other client's value did not survive: %s, found %v, error %v", valueDiff(v, []byte("theirs")), found, err)
				}
			})
		}
	}
}

// The cell a deletion writes to keep the library from sending it twice is gone
// with the rest, and a column that is not the store's stays.
func TestADeletionLeavesNothingOfItsOwn(t *testing.T) {
	e := server(t)
	cfg := e.config(e.newTable(t))
	s := openStore(t, cfg)
	raw := e.rawClient(t).Open(cfg.Table)
	ctx := t.Context()
	foreign := bt.NewMutation()
	foreign.Set(bigtable.DefaultFamily, "foreign", bt.Now(), []byte("x"))
	if err := raw.Apply(ctx, "shared", foreign); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "mine", []byte("v")); err != nil {
		t.Fatal(err)
	}
	for _, remove := range []func() error{
		func() error { return s.DeleteMany(ctx, []string{"mine", "shared", "absent"}) },
		func() error { return s.Delete(ctx, "absent") },
	} {
		if err := remove(); err != nil {
			t.Fatal(err)
		}
	}
	for key, want := range map[string]int{"mine": 0, "absent": 0, "shared": 1} {
		row, err := raw.ReadRow(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if n := len(row[bigtable.DefaultFamily]); n != want {
			t.Errorf("after the deletion the row %s holds %d cells, want %d", key, n, want)
		}
	}
}
