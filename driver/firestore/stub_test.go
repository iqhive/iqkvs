package firestore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/iqhive/iqkvs"
)

// stub is a scripted Firestore server in this process, over bufconn.
//
// It is not a fake of Firestore: it decides nothing about Firestore's
// behaviour and only answers each call the way the test scripted it, recording
// what was asked. What it proves is the driver's own logic: which requests it
// sends, what it does with an answer, and that it sends each request once.
// Conformance is decided against the emulator, never against this.
type stub struct {
	pb.UnimplementedFirestoreServer

	mu       sync.Mutex
	calls    map[string]int
	requests map[string][]proto.Message
	headers  []metadata.MD

	// The scripted answers. A nil one gives the default: an empty query, a
	// count of zero, every document missing, a commit that succeeds.
	runQuery    func(n int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error
	aggregation func(n int, req *pb.RunAggregationQueryRequest) (int64, error)
	batchGet    func(n int, req *pb.BatchGetDocumentsRequest, stream pb.Firestore_BatchGetDocumentsServer) error
	commit      func(n int, req *pb.CommitRequest) (*pb.CommitResponse, error)
	batchWrite  func(n int, req *pb.BatchWriteRequest) (*pb.BatchWriteResponse, error)
	begin       func(n int) error
	rollback    func(n int) error
}

var stubTime = timestamppb.New(time.Date(2026, 10, 4, 12, 0, 0, 0, time.UTC))

// record notes a call and returns how many of its method came before.
func (s *stub) record(ctx context.Context, method string, req proto.Message) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.calls == nil {
		s.calls, s.requests = map[string]int{}, map[string][]proto.Message{}
	}
	n := s.calls[method]
	s.calls[method]++
	s.requests[method] = append(s.requests[method], proto.Clone(req))
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		s.headers = append(s.headers, md.Copy())
	}
	return n
}

func (s *stub) count(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[method]
}

func (s *stub) sent(method string) []proto.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests[method])
}

func (s *stub) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		n += c
	}
	return n
}

func (s *stub) RunQuery(req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
	n := s.record(stream.Context(), "RunQuery", req)
	if s.runQuery != nil {
		return s.runQuery(n, req, stream)
	}
	return stream.Send(&pb.RunQueryResponse{ReadTime: stubTime})
}

func (s *stub) RunAggregationQuery(req *pb.RunAggregationQueryRequest, stream pb.Firestore_RunAggregationQueryServer) error {
	n := s.record(stream.Context(), "RunAggregationQuery", req)
	var c int64
	if s.aggregation != nil {
		var err error
		if c, err = s.aggregation(n, req); err != nil {
			return err
		}
	}
	return stream.Send(&pb.RunAggregationQueryResponse{ReadTime: stubTime, Result: &pb.AggregationResult{
		AggregateFields: map[string]*pb.Value{"n": {ValueType: &pb.Value_IntegerValue{IntegerValue: c}}},
	}})
}

func (s *stub) BatchGetDocuments(req *pb.BatchGetDocumentsRequest, stream pb.Firestore_BatchGetDocumentsServer) error {
	n := s.record(stream.Context(), "BatchGetDocuments", req)
	if s.batchGet != nil {
		return s.batchGet(n, req, stream)
	}
	for _, name := range req.GetDocuments() {
		if err := stream.Send(&pb.BatchGetDocumentsResponse{Result: &pb.BatchGetDocumentsResponse_Missing{Missing: name}, ReadTime: stubTime}); err != nil {
			return err
		}
	}
	return nil
}

func (s *stub) Commit(ctx context.Context, req *pb.CommitRequest) (*pb.CommitResponse, error) {
	n := s.record(ctx, "Commit", req)
	if s.commit != nil {
		return s.commit(n, req)
	}
	return committed(req), nil
}

func committed(req *pb.CommitRequest) *pb.CommitResponse {
	resp := &pb.CommitResponse{CommitTime: stubTime}
	for range req.GetWrites() {
		resp.WriteResults = append(resp.WriteResults, &pb.WriteResult{UpdateTime: stubTime})
	}
	return resp
}

func (s *stub) BatchWrite(ctx context.Context, req *pb.BatchWriteRequest) (*pb.BatchWriteResponse, error) {
	n := s.record(ctx, "BatchWrite", req)
	if s.batchWrite != nil {
		return s.batchWrite(n, req)
	}
	resp := &pb.BatchWriteResponse{}
	for range req.GetWrites() {
		resp.WriteResults = append(resp.WriteResults, &pb.WriteResult{UpdateTime: stubTime})
		resp.Status = append(resp.Status, status.New(codes.OK, "").Proto())
	}
	return resp, nil
}

func (s *stub) BeginTransaction(ctx context.Context, req *pb.BeginTransactionRequest) (*pb.BeginTransactionResponse, error) {
	n := s.record(ctx, "BeginTransaction", req)
	if s.begin != nil {
		if err := s.begin(n); err != nil {
			return nil, err
		}
	}
	return &pb.BeginTransactionResponse{Transaction: []byte(fmt.Sprintf("txn-%d", n))}, nil
}

func (s *stub) Rollback(ctx context.Context, req *pb.RollbackRequest) (*emptypb.Empty, error) {
	n := s.record(ctx, "Rollback", req)
	if s.rollback != nil {
		if err := s.rollback(n); err != nil {
			return nil, err
		}
	}
	return &emptypb.Empty{}, nil
}

// serve starts the stub and returns a connection to it.
func (s *stub) serve(t *testing.T) *grpc.ClientConn {
	t.Helper()
	l := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterFirestoreServer(srv, s)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// openStub opens a store over the stub, with a client the store builds from
// the connection, which carries the generated client's default call options,
// retries included, so that the driver's own option is what turns them off.
func openStub(t *testing.T, s *stub, adjust ...func(*Config)) (*Store, error) {
	t.Helper()
	conn := s.serve(t)
	cfg := Config{
		ProjectID:     "p",
		Collection:    "kv",
		ClientOptions: []option.ClientOption{option.WithGRPCConn(conn), option.WithoutAuthentication()},
	}
	for _, fn := range adjust {
		fn(&cfg)
	}
	st, err := Open(context.Background(), cfg)
	if st != nil {
		t.Cleanup(func() { _ = st.Close() })
	}
	return st, err
}

func mustOpenStub(t *testing.T, s *stub, adjust ...func(*Config)) *Store {
	t.Helper()
	st, err := openStub(t, s, adjust...)
	if err != nil {
		t.Fatalf("Open over the stub: %v", err)
	}
	return st
}

// storedFields is a document's fields as a store of the default encoding
// writes them for a persistent key.
func storedFields(value []byte) map[string]*pb.Value {
	f := fields(value, time.Time{})
	f[fieldNonce] = nonce('s')
	return f
}

// refuseDesc refuses a descending query, as the emulator does.
func refuseDesc(_ int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
	if o := req.GetStructuredQuery().GetOrderBy(); len(o) > 0 && o[0].GetDirection() == pb.StructuredQuery_DESCENDING {
		return status.Error(codes.FailedPrecondition, "Firestore does not support descending key scans")
	}
	return stream.Send(&pb.RunQueryResponse{ReadTime: stubTime})
}

// Open's first check decides reachability, and its refusals say what they
// mean: a missing database, a database in the other mode, credentials that
// may not read.
func TestStubTheOpenProbeRefusals(t *testing.T) {
	for _, tc := range []struct {
		code    codes.Code
		invalid bool
		says    string
	}{
		{codes.NotFound, true, "does not exist; this driver creates nothing"},
		{codes.FailedPrecondition, true, "not a Native-mode database"},
		// Reject the invalid-argument form as well as failed precondition.
		{codes.InvalidArgument, true, "speaks only Native mode"},
		{codes.PermissionDenied, false, "PermissionDenied"},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			s := &stub{runQuery: func(int, *pb.RunQueryRequest, pb.Firestore_RunQueryServer) error {
				return status.Error(tc.code, "refused")
			}}
			st, err := openStub(t, s)
			if st != nil || err == nil {
				t.Fatalf("Open over a refused probe returned a store %v and %v", st != nil, err)
			}
			if errors.Is(err, iqkvs.ErrInvalidArgument) != tc.invalid || !strings.Contains(err.Error(), tc.says) {
				t.Errorf("a probe refused with %s returned %v", tc.code, err)
			}
			if n := s.count("RunQuery"); n != 1 {
				t.Errorf("the refused probe was sent %d times", n)
			}
		})
	}
}

// refuseDescAsProduction refuses a descending query as a production database
// without a __name__ descending index does, which is what a default
// production database is: the code is the emulator's, the text another.
func refuseDescAsProduction(_ int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
	if o := req.GetStructuredQuery().GetOrderBy(); len(o) > 0 && o[0].GetDirection() == pb.StructuredQuery_DESCENDING {
		return status.Error(codes.FailedPrecondition, "The query requires an index. You can create it here: https://console.example/create_composite=x")
	}
	return stream.Send(&pb.RunQueryResponse{ReadTime: stubTime})
}

// A production database refuses a descending key scan until a __name__
// descending index exists for the collection group, with the code the
// emulator uses and other text, as checked on 2026-09-16: auto chooses the
// offset walk there, and native is refused at Open, naming the index and not
// the server's text.
func TestStubADefaultProductionDatabaseGivesTheOffsetWalk(t *testing.T) {
	auto := mustOpenStub(t, &stub{runQuery: refuseDescAsProduction})
	if d := auto.Descriptor(); d.SupportFor(iqkvs.CapOrderedScan) != iqkvs.EmulatedStrong || !d.Scan.Ordered || auto.reverse != ReverseScanOffset {
		t.Errorf("auto over a database without the descending index gives ordered scan %v, reverse %v", d.SupportFor(iqkvs.CapOrderedScan), auto.reverse)
	}
	st, err := openStub(t, &stub{runQuery: refuseDescAsProduction}, func(c *Config) { c.ReverseScan = ReverseScanNative })
	if st != nil || !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "__name__ descending index") ||
		strings.Contains(err.Error(), "create_composite") {
		t.Errorf("native over a database without the descending index opened a store %v with %v", st != nil, err)
	}
}

// The descriptor follows what the probes found, and a probe's transient
// failure fails Open rather than demoting a capability for the store's life.
func TestStubTheDescriptorFollowsTheProbes(t *testing.T) {
	native := mustOpenStub(t, &stub{}).Descriptor()
	if native.SupportFor(iqkvs.CapOrderedScan) != iqkvs.Native || !native.Capabilities.Has(iqkvs.CapExactLen) {
		t.Errorf("a database serving descending scans and the expiry count gives ordered scan %v, exact length %v",
			native.SupportFor(iqkvs.CapOrderedScan), native.Capabilities.Has(iqkvs.CapExactLen))
	}
	offset := mustOpenStub(t, &stub{runQuery: refuseDesc, aggregation: func(int, *pb.RunAggregationQueryRequest) (int64, error) {
		return 0, status.Error(codes.FailedPrecondition, "the query requires an index")
	}}).Descriptor()
	if offset.SupportFor(iqkvs.CapOrderedScan) != iqkvs.EmulatedStrong || offset.Capabilities.Has(iqkvs.CapExactLen) {
		t.Errorf("a database refusing descending scans and the expiry count gives ordered scan %v, exact length %v",
			offset.SupportFor(iqkvs.CapOrderedScan), offset.Capabilities.Has(iqkvs.CapExactLen))
	}
	refused := mustOpenStub(t, &stub{}, func(c *Config) { c.ReverseScan = ReverseScanRefuse })
	if refused.Descriptor().Capabilities.Has(iqkvs.CapOrderedScan) {
		t.Error("reverse=refuse still claims an ordered scan")
	}

	for name, s := range map[string]*stub{
		"descending": {runQuery: func(_ int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
			if o := req.GetStructuredQuery().GetOrderBy(); len(o) > 0 && o[0].GetDirection() == pb.StructuredQuery_DESCENDING {
				return status.Error(codes.Unavailable, "a dropped packet")
			}
			return stream.Send(&pb.RunQueryResponse{ReadTime: stubTime})
		}},
		"count": {aggregation: func(int, *pb.RunAggregationQueryRequest) (int64, error) {
			return 0, status.Error(codes.Unavailable, "a dropped packet")
		}},
	} {
		if st, err := openStub(t, s); st != nil || !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Errorf("a transient failure of the %s probe opened a store %v with %v; want Open to fail as unavailable", name, st != nil, err)
		}
	}
}

// Every request reaches the server once. The generated client's defaults
// retry each of these codes on these methods; the driver turns that off, and
// the server, which sees retries at every layer, counts.
func TestStubNothingIsRetried(t *testing.T) {
	codesFor := map[string]codes.Code{
		"BatchGetDocuments": codes.Unavailable, "RunQuery": codes.Unavailable, "RunAggregationQuery": codes.Unavailable,
		"Commit": codes.Unavailable, "BatchWrite": codes.Aborted, "BeginTransaction": codes.Unavailable,
	}
	fail := func(method string) func() error {
		return func() error { return status.Error(codesFor[method], "transient") }
	}
	s := &stub{}
	st := mustOpenStub(t, s)
	s.batchGet = func(int, *pb.BatchGetDocumentsRequest, pb.Firestore_BatchGetDocumentsServer) error {
		return fail("BatchGetDocuments")()
	}
	s.runQuery = func(int, *pb.RunQueryRequest, pb.Firestore_RunQueryServer) error { return fail("RunQuery")() }
	s.aggregation = func(int, *pb.RunAggregationQueryRequest) (int64, error) { return 0, fail("RunAggregationQuery")() }
	s.commit = func(int, *pb.CommitRequest) (*pb.CommitResponse, error) { return nil, fail("Commit")() }
	s.batchWrite = func(int, *pb.BatchWriteRequest) (*pb.BatchWriteResponse, error) { return nil, fail("BatchWrite")() }
	s.begin = func(int) error { return fail("BeginTransaction")() }
	s.rollback = func(int) error { return status.Error(codes.Unavailable, "transient") }
	ctx := t.Context()
	for method, run := range map[string]func() error{
		"BatchGetDocuments":   func() error { _, _, err := st.Get(ctx, "k"); return err },
		"RunQuery":            func() error { return st.Ping(ctx) },
		"RunAggregationQuery": func() error { _, err := st.Len(ctx); return err },
		"Commit":              func() error { return st.Set(ctx, "k", []byte("v")) },
		"BatchWrite":          func() error { return st.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}}) },
		"BeginTransaction": func() error {
			return st.Txn(ctx, func(iqkvs.Tx) error { return nil })
		},
	} {
		before := s.count(method)
		if err := run(); err == nil {
			t.Errorf("%s answered %s succeeded", method, codesFor[method])
		}
		if method == "BeginTransaction" {
			// An aborted begin would rerun; an unavailable one does not.
			if n := s.count(method) - before; n != 1 {
				t.Errorf("BeginTransaction answered Unavailable reached the server %d times", n)
			}
			continue
		}
		if n := s.count(method) - before; n != 1 {
			t.Errorf("%s answered %s reached the server %d times; nothing may retry it", method, codesFor[method], n)
		}
	}
	// A rollback is best effort and sent once.
	s.begin = nil
	before := s.count("Rollback")
	_ = st.Txn(ctx, func(iqkvs.Tx) error { return errors.New("the function failed") })
	if n := s.count("Rollback") - before; n != 1 {
		t.Errorf("Rollback answered Unavailable reached the server %d times", n)
	}
}

// A server's refusal reaches the caller as its code alone: a key planted in
// the message and in a detail, raw and encoded, appears in no rendering of the
// error, and the code is still reachable.
func TestStubTheServersTextNeverReachesTheError(t *testing.T) {
	const key = "secret-key-1"
	s := &stub{}
	st := mustOpenStub(t, s)
	encoded := st.keys.encode(key)
	planted, _ := status.New(codes.AlreadyExists, "entity already exists: path=/kv/"+encoded+" key "+key).
		WithDetails(&pb.Document{Name: st.collection + "/" + encoded, Fields: fields([]byte(key), time.Time{})})
	s.commit = func(int, *pb.CommitRequest) (*pb.CommitResponse, error) { return nil, planted.Err() }
	err := st.Set(t.Context(), key, []byte("v"))
	if err == nil {
		t.Fatal("a refused commit succeeded")
	}
	st2 := status.Convert(err)
	for what, text := range map[string]string{
		"Error":            err.Error(),
		"%+v":              fmt.Sprintf("%+v", err),
		"%#v":              fmt.Sprintf("%#v", err),
		"status message":   st2.Message(),
		"status rendering": fmt.Sprint(st2.Proto()),
	} {
		if strings.Contains(text, key) || strings.Contains(text, encoded) {
			t.Errorf("the key reached the error's %s", what)
		}
	}
	if st2.Code() != codes.AlreadyExists || len(st2.Details()) != 0 {
		t.Errorf("the error's status is %v with %d details; want the code and no details", st2.Code(), len(st2.Details()))
	}
	var grpcStatus interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &grpcStatus) || grpcStatus.GRPCStatus().Code() != codes.AlreadyExists {
		t.Error("errors.As does not reach the server's code")
	}
}

// An owned client writes no log of its own, even when the environment asks the
// client library for debug logging, which would print whole requests.
func TestStubTheClientLibraryLogsNothing(t *testing.T) {
	t.Setenv("GOOGLE_SDK_GO_LOGGING_LEVEL", "debug")
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := os.Stderr
	os.Stderr = w
	restored := false
	restore := func() {
		if !restored {
			os.Stderr = stderr
			_ = w.Close()
			restored = true
		}
	}
	defer restore()
	s := &stub{}
	st := mustOpenStub(t, s)
	_ = st.Set(t.Context(), "secret-key-2", []byte("secret-value"))
	_, _, _ = st.Get(t.Context(), "secret-key-2")
	restore()
	out, _ := io.ReadAll(r)
	if len(out) != 0 {
		t.Errorf("the client library wrote %d bytes to standard error with debug logging asked for", len(out))
	}
}

// Every call carries both routing headers, neither with a key.
func TestStubRoutingHeaders(t *testing.T) {
	s := &stub{}
	st := mustOpenStub(t, s)
	if err := st.Set(t.Context(), "secret-key-3", []byte("v")); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.headers) == 0 {
		t.Fatal("no call recorded its headers")
	}
	for _, md := range s.headers {
		prefix := md.Get(resourcePrefixHeader)
		params := strings.Join(md.Get("x-goog-request-params"), ",")
		if len(prefix) != 1 || prefix[0] != "projects/p/databases/(default)" ||
			!strings.Contains(params, "database=") && !strings.Contains(params, "parent=") {
			t.Errorf("a call carried resource prefix %d values and request params of %d bytes", len(prefix), len(params))
		}
		for _, v := range md {
			if strings.Contains(strings.Join(v, ","), "secret-key") {
				t.Error("a header carries a key")
			}
		}
	}
}

// The server collapses a name asked for twice and answers in any order; the
// results come back in the keys' order with every duplicate answered.
func TestStubGetManyRealignsTheAnswers(t *testing.T) {
	s := &stub{}
	st := mustOpenStub(t, s)
	s.batchGet = func(_ int, req *pb.BatchGetDocumentsRequest, stream pb.Firestore_BatchGetDocumentsServer) error {
		names := slices.Clone(req.GetDocuments())
		slices.Reverse(names)
		for _, name := range names {
			if strings.HasSuffix(name, st.keys.encode("absent")) {
				if err := stream.Send(&pb.BatchGetDocumentsResponse{Result: &pb.BatchGetDocumentsResponse_Missing{Missing: name}}); err != nil {
					return err
				}
				continue
			}
			key, _ := st.keys.decode(name[strings.LastIndexByte(name, '/')+1:])
			doc := &pb.Document{Name: name, Fields: storedFields([]byte("value of " + key)), UpdateTime: stubTime}
			if err := stream.Send(&pb.BatchGetDocumentsResponse{Result: &pb.BatchGetDocumentsResponse_Found{Found: doc}}); err != nil {
				return err
			}
		}
		return nil
	}
	keys := []string{"b", "a", "absent", "b", "c"}
	// The results follow what dst already holds, which may name a key of this
	// call and stays as it was.
	got, err := st.GetMany(t.Context(), keys, []iqkvs.GetResult{{Key: "a", Value: []byte("earlier"), Found: true}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1+len(keys) || got[0].Key != "a" || string(got[0].Value) != "earlier" {
		t.Fatalf("GetMany of %d keys after one result returned %d, and did not keep the first", len(keys), len(got))
	}
	got = got[1:]
	if req := s.sent("BatchGetDocuments"); len(req) != 1 || len(req[0].(*pb.BatchGetDocumentsRequest).GetDocuments()) != 4 {
		t.Errorf("GetMany of five keys, one repeated, asked for %d names", len(req[0].(*pb.BatchGetDocumentsRequest).GetDocuments()))
	}
	for i, k := range keys {
		want := k != "absent"
		if got[i].Key != k || got[i].Found != want || (want && string(got[i].Value) != "value of "+k) {
			t.Errorf("result %d is for the wrong key or has the wrong value: found %v", i, got[i].Found)
		}
	}
}

// BatchWrite refuses a request naming one document twice and may apply out of
// order, so a key named twice in SetMany is sent in a later request.
func TestStubSetManySplitsDuplicates(t *testing.T) {
	s := &stub{}
	st := mustOpenStub(t, s)
	if err := st.SetMany(t.Context(), []iqkvs.SetItem{
		{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("1")}, {Key: "a", Value: []byte("2")}, {Key: "a", Value: []byte("3")},
	}); err != nil {
		t.Fatal(err)
	}
	reqs := s.sent("BatchWrite")
	if len(reqs) != 3 {
		t.Fatalf("SetMany naming a key three times sent %d requests, want 3", len(reqs))
	}
	for i, r := range reqs {
		seen := map[string]bool{}
		for _, w := range r.(*pb.BatchWriteRequest).GetWrites() {
			if seen[w.GetUpdate().GetName()] {
				t.Errorf("request %d names one document twice", i)
			}
			seen[w.GetUpdate().GetName()] = true
		}
	}
	last := reqs[2].(*pb.BatchWriteRequest).GetWrites()
	if len(last) != 1 || string(last[0].GetUpdate().GetFields()[fieldValue].GetBytesValue()) != "3" {
		t.Error("the last request is not the key's last write")
	}
}

// A scan page is bounded in value bytes: the server streams large documents,
// the driver stops reading at the bound, cancels that page's stream, and
// starts the next page after the last document it kept.
func TestStubAScanPageIsBoundedInBytes(t *testing.T) {
	const big = 1 << 20
	s := &stub{}
	st := mustOpenStub(t, s)
	var cancelled sync.WaitGroup
	cancelled.Add(1)
	ids := make([]string, 40)
	for i := range ids {
		ids[i] = st.keys.encode(fmt.Sprintf("k%02d", i))
	}
	s.runQuery = func(_ int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
		start := 0
		first := req.GetStructuredQuery().GetStartAt() == nil
		if c := req.GetStructuredQuery().GetStartAt(); c != nil {
			after := c.GetValues()[0].GetReferenceValue()
			start = slices.Index(ids, after[strings.LastIndexByte(after, '/')+1:]) + 1
		}
		for i := start; i < len(ids); i++ {
			doc := &pb.Document{Name: st.collection + "/" + ids[i], Fields: storedFields(make([]byte, big)), UpdateTime: stubTime}
			if err := stream.Send(&pb.RunQueryResponse{Document: doc, ReadTime: stubTime}); err != nil {
				if first {
					cancelled.Done()
				}
				return err
			}
			if first && i == start+scanPageBytes/big+4 {
				// Far past the bound: the driver should have stopped by now.
				select {
				case <-stream.Context().Done():
					cancelled.Done()
					return stream.Context().Err()
				case <-time.After(5 * time.Second):
					return status.Error(codes.DeadlineExceeded, "the driver kept reading past its bound")
				}
			}
		}
		return nil
	}
	n := 0
	for _, err := range st.Scan(t.Context(), iqkvs.ScanOptions{Unbounded: true, Values: true}) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n != len(ids) {
		t.Errorf("a scan of %d large documents yielded %d", len(ids), n)
	}
	cancelled.Wait()
	reqs := s.sent("RunQuery")
	// Two of these are Open's probes; the rest are pages.
	pages := reqs[2:]
	if len(pages) < 3 {
		t.Fatalf("forty one-mebibyte documents were read in %d pages; want each page bounded to %d bytes", len(pages), scanPageBytes)
	}
	second := pages[1].(*pb.RunQueryRequest)
	after := second.GetStructuredQuery().GetStartAt().GetValues()[0].GetReferenceValue()
	if !strings.HasSuffix(after, "/"+ids[scanPageBytes/big-1]) || second.GetReadTime() == nil {
		t.Errorf("the second page starts after a name of %d bytes, read time set %v; want after the last kept document, at the first page's read time",
			len(after), second.GetReadTime() != nil)
	}
}

// The zero version takes the create path and a delete expecting absence
// sends nothing; a version of another key sends nothing.
func TestStubVersionShapes(t *testing.T) {
	s := &stub{}
	st := mustOpenStub(t, s)
	ctx := t.Context()
	if ok, _, err := st.CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{}); err != nil || !ok {
		t.Fatalf("the zero version over the stub returned %v, %v", ok, err)
	}
	reqs := s.sent("Commit")
	if pre := reqs[len(reqs)-1].(*pb.CommitRequest).GetWrites()[0].GetCurrentDocument(); pre == nil || pre.GetExists() || pre.GetUpdateTime() != nil {
		t.Errorf("the zero version's commit carries precondition %v, want exists=false", pre)
	}
	before := s.total()
	other := st.versionOf("other", stubTime, time.Time{})
	if ok, _, err := st.CompareAndSwap(ctx, "k", other, []byte("v"), iqkvs.WriteOptions{}); err != nil || ok {
		t.Errorf("a version of another key returned %v, %v", ok, err)
	}
	if ok, err := st.CompareAndDelete(ctx, "k", iqkvs.Version{}); err != nil || ok {
		t.Errorf("a delete expecting absence returned %v, %v", ok, err)
	}
	if n := s.total() - before; n != 0 {
		t.Errorf("a version of another key and a delete expecting absence sent %d requests", n)
	}
	mine := st.versionOf("k", stubTime, time.Time{})
	if ok, _, err := st.CompareAndSwap(ctx, "k", mine, []byte("w"), iqkvs.WriteOptions{}); err != nil || !ok {
		t.Fatalf("a version of the key returned %v, %v", ok, err)
	}
	reqs = s.sent("Commit")
	if pre := reqs[len(reqs)-1].(*pb.CommitRequest).GetWrites()[0].GetCurrentDocument(); pre.GetUpdateTime() == nil ||
		micros(pre.GetUpdateTime()) != micros(stubTime) {
		t.Error("a version's commit does not carry its update time as the precondition")
	}
	s.commit = func(int, *pb.CommitRequest) (*pb.CommitResponse, error) {
		return nil, status.Error(codes.FailedPrecondition, "stale")
	}
	if ok, _, err := st.CompareAndSwap(ctx, "k", mine, []byte("w"), iqkvs.WriteOptions{}); err != nil || ok {
		t.Errorf("a refused precondition returned %v, %v; want a false outcome", ok, err)
	}
}

// Every timestamp the driver sends has microsecond precision, which Firestore
// requires, however fine the clock it is given.
func TestStubTimestampsHaveMicrosecondPrecision(t *testing.T) {
	s := &stub{}
	st := mustOpenStub(t, s, func(c *Config) {
		c.Clock = func() time.Time { return time.Date(2026, 10, 4, 12, 0, 0, 123_456_789, time.UTC) }
	})
	ctx := t.Context()
	if err := st.SetTTL(ctx, "k", []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Len(ctx); err != nil {
		t.Fatal(err)
	}
	var seen []*timestamppb.Timestamp
	for _, m := range append(s.sent("Commit"), s.sent("RunAggregationQuery")...) {
		walkTimestamps(m.ProtoReflect().Interface(), &seen)
	}
	if len(seen) == 0 {
		t.Fatal("no timestamp was sent")
	}
	for _, ts := range seen {
		if ts.GetNanos()%1000 != 0 {
			t.Errorf("a timestamp was sent with %d nanoseconds", ts.GetNanos())
		}
	}
}

// walkTimestamps collects the timestamp values of the messages these tests
// look at: field values and filter values.
func walkTimestamps(m proto.Message, out *[]*timestamppb.Timestamp) {
	switch v := m.(type) {
	case *pb.CommitRequest:
		for _, w := range v.GetWrites() {
			for _, f := range w.GetUpdate().GetFields() {
				if ts := f.GetTimestampValue(); ts != nil {
					*out = append(*out, ts)
				}
			}
		}
	case *pb.RunAggregationQueryRequest:
		where := v.GetStructuredAggregationQuery().GetStructuredQuery().GetWhere()
		for _, f := range where.GetCompositeFilter().GetFilters() {
			if ts := f.GetFieldFilter().GetValue().GetTimestampValue(); ts != nil {
				*out = append(*out, ts)
			}
		}
	}
}

// A scan that has run longer than the guard ends with a timeout, before
// Firestore's read window closes, and a failed precondition on a page at the
// scan's read time is that window closing.
func TestStubAScanEndsBeforeTheReadWindowCloses(t *testing.T) {
	docs := func(st *Store) func(int, *pb.RunQueryRequest, pb.Firestore_RunQueryServer) error {
		return func(_ int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
			for i := range 2 {
				doc := &pb.Document{Name: st.collection + "/" + st.keys.encode(strconv.Itoa(i)), Fields: storedFields([]byte("v")), UpdateTime: stubTime}
				if err := stream.Send(&pb.RunQueryResponse{Document: doc, ReadTime: stubTime}); err != nil {
					return err
				}
			}
			return nil
		}
	}
	s := &stub{}
	st := mustOpenStub(t, s, func(c *Config) { c.ScanPage = 2 })
	s.runQuery = docs(st)
	st.elapsed = func(time.Time) time.Duration { return 56 * time.Minute }
	var last error
	n := 0
	for _, err := range st.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			last = err
			break
		}
		n++
	}
	if op := new(iqkvs.OpError); !errors.As(last, &op) || op.Kind != iqkvs.KindTimeout || op.Retry != iqkvs.RetryNever || n != 2 {
		t.Errorf("a scan aged past the guard yielded %d keys and ended with %v", n, last)
	}

	s2 := &stub{}
	st2 := mustOpenStub(t, s2, func(c *Config) { c.ScanPage = 2 })
	s2.runQuery = func(_ int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
		if req.GetReadTime() != nil {
			return status.Error(codes.FailedPrecondition, "The requested 'read_time' is too old.")
		}
		return docs(st2)(0, req, stream)
	}
	last = nil
	for _, err := range st2.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			last = err
		}
	}
	if op := new(iqkvs.OpError); !errors.As(last, &op) || op.Kind != iqkvs.KindTimeout || !errors.Is(last, iqkvs.ErrTimeout) {
		t.Errorf("a page refused at the scan's read time ended the scan with %v", last)
	}
}

// On a database serving descending key scans a reverse walk is a descending
// query that pages downwards from the last name it read.
func TestStubNativeReverseRequestShape(t *testing.T) {
	s := &stub{}
	st := mustOpenStub(t, s, func(c *Config) { c.ScanPage = 2 })
	s.runQuery = func(_ int, req *pb.RunQueryRequest, stream pb.Firestore_RunQueryServer) error {
		keys := []string{"d", "c"}
		if req.GetStructuredQuery().GetStartAt() != nil {
			keys = []string{"b"}
		}
		for _, k := range keys {
			doc := &pb.Document{Name: st.collection + "/" + st.keys.encode(k), Fields: storedFields([]byte("v")), UpdateTime: stubTime}
			if err := stream.Send(&pb.RunQueryResponse{Document: doc, ReadTime: stubTime}); err != nil {
				return err
			}
		}
		return nil
	}
	var got []string
	for k, err := range st.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, k)
	}
	if strings.Join(got, ",") != "d,c,b" {
		t.Errorf("a native reverse walk yielded %v", got)
	}
	reqs := s.sent("RunQuery")
	pages := reqs[len(reqs)-2:]
	for i, r := range pages {
		q := r.(*pb.RunQueryRequest).GetStructuredQuery()
		if q.GetOrderBy()[0].GetDirection() != pb.StructuredQuery_DESCENDING {
			t.Errorf("page %d is not a descending query", i)
		}
	}
	second := pages[1].(*pb.RunQueryRequest)
	c := second.GetStructuredQuery().GetStartAt()
	if c == nil || c.GetBefore() || !strings.HasSuffix(c.GetValues()[0].GetReferenceValue(), "/"+st.keys.encode("c")) || second.GetReadTime() == nil {
		t.Error("the second page does not start after the last name read, at the first page's read time")
	}
}
