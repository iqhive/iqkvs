package firestore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	vkit "cloud.google.com/go/firestore/apiv1"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/dsn"
)

// valueDiff describes a value read back against the one expected by their
// lengths and whether they are equal, so that a failure message carries no
// value.
func valueDiff(got, want []byte) string {
	return fmt.Sprintf("%d bytes (want %d, equal %v)", len(got), len(want), bytes.Equal(got, want))
}

// resultDiff describes one result of GetMany without its key or its value.
func resultDiff(r iqkvs.GetResult, want []byte) string {
	return fmt.Sprintf("found %v, %s, error %v", r.Found, valueDiff(r.Value, want), r.Err)
}

// opError returns the OpError err wraps, failing the test when there is none.
func opError(t *testing.T, err error) *iqkvs.OpError {
	t.Helper()
	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		t.Fatalf("got %v, not an OpError", err)
	}
	return op
}

func mustParse(t testing.TB, raw string) dsn.URL {
	t.Helper()
	u, err := dsn.Parse(raw)
	if err != nil {
		t.Fatalf("parsing a connection string: %v", err)
	}
	return u
}

// Every bound Validate states is enforced, and each refusal is an invalid
// argument, so a configuration that cannot work never reaches a server.
func TestValidateRefusesEachBound(t *testing.T) {
	base := firestore.Config{ProjectID: "p", Collection: "c"}
	if err := base.Validate(); err != nil {
		t.Fatalf("the base configuration is refused: %v", err)
	}
	lent, err := vkit.NewClient(context.Background(), option.WithEndpoint("127.0.0.1:1"), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer lent.Close()
	for _, tc := range []struct {
		name   string
		adjust func(*firestore.Config)
		want   string
	}{
		{"NoProject", func(c *firestore.Config) { c.ProjectID = "" }, "the project is empty"},
		{"ProjectUppercase", func(c *firestore.Config) { c.ProjectID = "My-Project" }, "the project is not a project ID"},
		{"ProjectTooLong", func(c *firestore.Config) { c.ProjectID = strings.Repeat("p", 101) }, "the project is not a project ID"},
		{"DatabaseTooShort", func(c *firestore.Config) { c.DatabaseID = "abc" }, "the database is not (default)"},
		{"DatabaseTooLong", func(c *firestore.Config) { c.DatabaseID = "a" + strings.Repeat("b", 63) }, "the database is not (default)"},
		{"DatabaseStartsWithADigit", func(c *firestore.Config) { c.DatabaseID = "1abc" }, "the database is not (default)"},
		{"DatabaseEndsWithAHyphen", func(c *firestore.Config) { c.DatabaseID = "abcd-" }, "the database is not (default)"},
		{"DatabaseUppercase", func(c *firestore.Config) { c.DatabaseID = "Abcd" }, "the database is not (default)"},
		{"NoCollection", func(c *firestore.Config) { c.Collection = "" }, "the collection is empty"},
		{"CollectionNamesADocument", func(c *firestore.Config) { c.Collection = "a/b" }, "names a document"},
		{"CollectionEmptySegment", func(c *firestore.Config) { c.Collection = "a//c" }, "is empty"},
		{"CollectionDot", func(c *firestore.Config) { c.Collection = "." }, "is . or .."},
		{"CollectionDotDot", func(c *firestore.Config) { c.Collection = "a/../c" }, "is . or .."},
		{"CollectionReserved", func(c *firestore.Config) { c.Collection = "__x__" }, "reserved form"},
		{"CollectionNotUTF8", func(c *firestore.Config) { c.Collection = "a\xff" }, "not valid UTF-8"},
		{"CollectionSegmentTooLong", func(c *firestore.Config) { c.Collection = strings.Repeat("c", 1501) }, "longer than 1500 bytes"},
		{"CollectionPathTooLong", func(c *firestore.Config) {
			c.Collection = strings.TrimSuffix(strings.Repeat(strings.Repeat("c", 1000)+"/", 5), "/")
		}, "leaves no room for a document ID"},
		{"KeyEncodingUnknown", func(c *firestore.Config) { c.KeyEncoding = "base32" }, "KeyEncoding must be"},
		{"ReverseScanUnknown", func(c *firestore.Config) { c.ReverseScan = "sideways" }, "ReverseScan must be"},
		{"ScanPageNegative", func(c *firestore.Config) { c.ScanPage = -1 }, "ScanPage is -1"},
		{"ScanPageTooLarge", func(c *firestore.Config) { c.ScanPage = 10001 }, "ScanPage is 10001"},
		{"GetChunkNegative", func(c *firestore.Config) { c.GetChunk = -1 }, "GetChunk is -1"},
		{"GetChunkTooLarge", func(c *firestore.Config) { c.GetChunk = 1001 }, "GetChunk is 1001"},
		{"WriteChunkNegative", func(c *firestore.Config) { c.WriteChunk = -1 }, "WriteChunk is -1"},
		{"WriteChunkTooLarge", func(c *firestore.Config) { c.WriteChunk = 501 }, "WriteChunk is 501"},
		{"CASAttemptsNegative", func(c *firestore.Config) { c.CASAttempts = -1 }, "CASAttempts is -1"},
		{"CASAttemptsTooLarge", func(c *firestore.Config) { c.CASAttempts = 10001 }, "CASAttempts is 10001"},
		{"TxnAttemptsNegative", func(c *firestore.Config) { c.TxnAttempts = -1 }, "TxnAttempts is -1"},
		{"TxnAttemptsTooLarge", func(c *firestore.Config) { c.TxnAttempts = 10001 }, "TxnAttempts is 10001"},
		{"MaxValueNegative", func(c *firestore.Config) { c.MaxValueBytes = -1 }, "MaxValueBytes is -1"},
		{"MaxValueOverADocument", func(c *firestore.Config) { c.MaxValueBytes = 1 << 20 }, "MaxValueBytes is 1048576"},
		{"OpenTimeoutNegative", func(c *firestore.Config) { c.OpenTimeout = -time.Second }, "OpenTimeout is negative"},
		{"EmulatorElsewhere", func(c *firestore.Config) { c.Emulator = "10.0.0.7:8080" }, "set InsecurePlaintext"},
		{"LentClientWithOptions", func(c *firestore.Config) {
			c.Client, c.ClientOptions = lent, []option.ClientOption{option.WithoutAuthentication()}
		}, "ClientOptions"},
		{"LentClientWithEmulator", func(c *firestore.Config) { c.Client, c.Emulator = lent, "localhost:8080" }, "Emulator"},
		{"LentClientWithInsecurePlaintext", func(c *firestore.Config) { c.Client, c.InsecurePlaintext = lent, true }, "InsecurePlaintext"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.adjust(&cfg)
			err := cfg.Validate()
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("Validate returned %v, want ErrInvalidArgument", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Validate returned %q, which does not say %q", err, tc.want)
			}
			if _, err := firestore.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("Open accepted what Validate refused: %v", err)
			}
		})
	}

	// The upper bounds themselves are accepted, and so are the forms a name
	// may take.
	edge := base
	edge.ScanPage, edge.GetChunk, edge.WriteChunk, edge.CASAttempts, edge.TxnAttempts = 10000, 1000, 500, 10000, 10000
	edge.ProjectID, edge.DatabaseID, edge.Collection = "example.com:my-project", "orders-db", "tenants/acme/kv"
	edge.MaxValueBytes = 1_046_000
	if err := edge.Validate(); err != nil {
		t.Errorf("the largest tunables, a domain-scoped project, a named database and a nested collection are refused: %v", err)
	}
	for _, ok := range []string{"____", "__a", "a__", "...", "(x)", "\x00"} {
		cfg := base
		cfg.Collection = ok
		if err := cfg.Validate(); err != nil {
			t.Errorf("a collection ID Firestore accepts, %d bytes, was refused: %v", len(ok), err)
		}
	}
}

// Every option a connection string carries reaches the configuration, and a
// value that is not of the option's type is refused rather than ignored.
func TestConnectionStringOptions(t *testing.T) {
	cfg, err := firestore.ConfigFromDSN(mustParse(t, "firestore://my-proj/orders-db/tenants/acme/kv?keys=hex&reverse=offset"+
		"&emulator=localhost:8080&scanpage=17&getchunk=23&writechunk=29&casattempts=31&txnattempts=37"+
		"&maxvalue=2KiB&name=second&opentimeout=3s"))
	if err != nil {
		t.Fatal(err)
	}
	want := firestore.Config{
		ProjectID: "my-proj", DatabaseID: "orders-db", Collection: "tenants/acme/kv",
		KeyEncoding: firestore.KeyEncodingHex, ReverseScan: firestore.ReverseScanOffset, Emulator: "localhost:8080",
		ScanPage: 17, GetChunk: 23, WriteChunk: 29, CASAttempts: 31, TxnAttempts: 37,
		MaxValueBytes: 2 << 10, Name: "second", OpenTimeout: 3 * time.Second,
	}
	if cfg.String() != want.String() {
		t.Errorf("the connection string gave %v, want %v", cfg, want)
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("a valid connection string's configuration is refused: %v", err)
	}
	def, err := firestore.ConfigFromDSN(mustParse(t, "firestore://p/(default)/kv"))
	if err != nil || def.DatabaseID != "(default)" || def.Collection != "kv" || def.ProjectID != "p" {
		t.Errorf("the default database's connection string gave %v, %v", def, err)
	}

	for _, bad := range []string{
		"keys=base32", "reverse=sideways", "scanpage=many", "getchunk=many", "writechunk=many",
		"casattempts=many", "txnattempts=many", "maxvalue=lots", "opentimeout=soon", "secret=x",
	} {
		t.Run(bad, func(t *testing.T) {
			u := mustParse(t, "firestore://p/(default)/c?"+bad)
			cfg, err := firestore.ConfigFromDSN(u)
			if err == nil {
				err = cfg.Validate()
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the configuration was not refused as invalid: %v", err)
			}
			if st, err := firestore.OpenDSN(t.Context(), u); err == nil {
				_ = iqkvs.Close(st)
				t.Error("OpenDSN opened a store from a connection string that is refused")
			}
		})
	}
	for _, bad := range []string{
		"firestore://p/(default)",
		"firestore://p",
		"firestore:///(default)/c",
		"firestore://p:8080/(default)/c",
		"firestore://p,q/(default)/c",
		"firestore://user:pass@p/(default)/c",
		"firestore://p//c",
		"firestore://p/(default)/c/d",
		"firestore://P/(default)/c",
		"firestore://p/(default)/c?emulator=firestore-emulator%3A8080",
	} {
		cfg, err := firestore.ConfigFromDSN(mustParse(t, bad))
		if err == nil {
			err = cfg.Validate()
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("a connection string of %d bytes that should be refused returned %v", len(bad), err)
		}
	}
}

// The descriptor says what the configuration and the probes say: a name
// labels the store, the encoding sets the key limit, reverse=refuse drops the
// ordered scan, and the emulator, which refuses descending key scans, gives the
// offset walk.
func TestDescriptorFollowsTheConfiguration(t *testing.T) {
	d := open(t).Descriptor()
	if !strings.HasPrefix(d.Implementation, "firestore (projects/"+project+"/databases/(default)/documents/") {
		t.Errorf("an unnamed store's implementation is %q", d.Implementation)
	}
	if d.Limits.MaxKeyBytes != 1124 || d.SupportFor(iqkvs.CapOrderedScan) != iqkvs.EmulatedStrong ||
		!d.Capabilities.Has(iqkvs.CapExactLen) || d.Ordering != iqkvs.Bytewise {
		t.Errorf("the default store over the emulator describes itself as %d-byte keys, ordered scan %v, exact length %v, ordering %v",
			d.Limits.MaxKeyBytes, d.SupportFor(iqkvs.CapOrderedScan), d.Capabilities.Has(iqkvs.CapExactLen), d.Ordering)
	}
	if d.Limits.MaxValueBytes <= 0 || d.Limits.MaxValueBytes > 1_048_487 || d.Limits.MaxBatchOps != 500 || d.Limits.MaxTxnOps != 500 {
		t.Errorf("the limits are %+v", d.Limits)
	}

	named := open(t, func(c *firestore.Config) {
		c.Name, c.KeyEncoding, c.ReverseScan, c.MaxValueBytes = "replica", firestore.KeyEncodingHex, firestore.ReverseScanRefuse, 4096
	}).Descriptor()
	if !strings.HasPrefix(named.Implementation, "replica: firestore (") {
		t.Errorf("a named store's implementation is %q", named.Implementation)
	}
	if named.Limits.MaxKeyBytes != 749 || named.Limits.MaxValueBytes != 4096 {
		t.Errorf("a hex store narrowed to 4096 bytes publishes %d-byte keys and %d-byte values",
			named.Limits.MaxKeyBytes, named.Limits.MaxValueBytes)
	}
	if named.Capabilities.Has(iqkvs.CapOrderedScan) || named.Scan.Ordered || named.Ordering != iqkvs.Unordered {
		t.Errorf("a store with reverse=refuse claims an order: %v, %v, %v",
			named.Capabilities.Has(iqkvs.CapOrderedScan), named.Scan.Ordered, named.Ordering)
	}

	cfg := config(t)
	cfg.ReverseScan = firestore.ReverseScanNative
	if _, err := firestore.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("reverse=native over the emulator, which refuses descending key scans, returned %v", err)
	}
}

// Each status the server can answer a write with is classified by its code,
// the server's message, which may quote the document name, is dropped, and the
// code is still reachable.
func TestEveryStatusIsClassified(t *testing.T) {
	f := newFaults(t)
	s := f.openOver(t)
	for _, tc := range []struct {
		code      codes.Code
		kind      iqkvs.ErrorKind
		retry     iqkvs.RetryClass
		ambiguous bool
	}{
		{codes.Aborted, iqkvs.KindConflict, iqkvs.RetryBackoff, false},
		{codes.Unavailable, iqkvs.KindNotAvailable, iqkvs.RetryUnsafe, true},
		{codes.Internal, iqkvs.KindNotAvailable, iqkvs.RetryUnsafe, true},
		{codes.Unknown, iqkvs.KindNotAvailable, iqkvs.RetryUnsafe, true},
		{codes.DeadlineExceeded, iqkvs.KindTimeout, iqkvs.RetryUnsafe, true},
		{codes.Canceled, iqkvs.KindTimeout, iqkvs.RetryNever, true},
		{codes.ResourceExhausted, iqkvs.KindCapacity, iqkvs.RetryBackoff, false},
		{codes.PermissionDenied, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{codes.Unauthenticated, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{codes.InvalidArgument, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{codes.NotFound, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{codes.FailedPrecondition, iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{codes.DataLoss, iqkvs.KindCorrupt, iqkvs.RetryNever, false},
		{codes.Unimplemented, iqkvs.KindUnsupported, iqkvs.RetryNever, false},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			f.inject(t, tc.code, methodCommit, 1)
			before := f.calls(methodCommit)
			err := s.Set(t.Context(), "k01", []byte("v"))
			op := opError(t, err)
			if op.Kind != tc.kind || op.Retry != tc.retry || op.Ambiguous != tc.ambiguous {
				t.Errorf("a write refused with %s is %v, %v, ambiguous %v; want %v, %v, ambiguous %v",
					tc.code, op.Kind, op.Retry, op.Ambiguous, tc.kind, tc.retry, tc.ambiguous)
			}
			if op.Operation != iqkvs.OpSet {
				t.Errorf("the error names %v, not Set", op.Operation)
			}
			if strings.Contains(err.Error(), "injected") || strings.Contains(err.Error(), "k01") {
				t.Error("the server's message reached the error text")
			}
			if got := status.Code(err); got != tc.code {
				t.Errorf("status.Code of the error is %v, want %v", got, tc.code)
			}
			if n := f.calls(methodCommit) - before; n != 1 {
				t.Errorf("a write refused with %s was sent %d times; nothing may retry it", tc.code, n)
			}
		})
	}

	// A read is never ambiguous, and Unknown on a read is unknown.
	for _, tc := range []struct {
		code  codes.Code
		kind  iqkvs.ErrorKind
		retry iqkvs.RetryClass
	}{
		{codes.Unavailable, iqkvs.KindNotAvailable, iqkvs.RetryBackoff},
		{codes.DeadlineExceeded, iqkvs.KindTimeout, iqkvs.RetryBackoff},
		{codes.Unknown, iqkvs.KindUnknown, iqkvs.RetryNever},
	} {
		t.Run("Read"+tc.code.String(), func(t *testing.T) {
			f.inject(t, tc.code, methodBatchGet, 1)
			before := f.calls(methodBatchGet)
			_, _, err := s.Get(t.Context(), "k01")
			op := opError(t, err)
			if op.Kind != tc.kind || op.Retry != tc.retry || op.Ambiguous {
				t.Errorf("a read refused with %s is %v, %v, ambiguous %v", tc.code, op.Kind, op.Retry, op.Ambiguous)
			}
			if n := f.calls(methodBatchGet) - before; n != 1 {
				t.Errorf("a read refused with %s was sent %d times; nothing may retry it", tc.code, n)
			}
		})
	}
}

// Each operation reports a refusal as its own failure, invalid and not
// ambiguous, reads and writes alike, since the server refused the request
// before applying it, rather than as a miss or a success.
func TestEveryOperationReportsARefusal(t *testing.T) {
	f := newFaults(t)
	s := f.openOver(t)
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	scan := func(o iqkvs.ScanOptions) error {
		for _, err := range s.Scan(ctx, o) {
			if err != nil {
				return err
			}
		}
		return nil
	}
	for _, tc := range []struct {
		name   string
		method string
		op     iqkvs.Operation
		run    func() error
	}{
		{"Get", methodBatchGet, iqkvs.OpGet, func() error { _, _, err := s.Get(ctx, "k"); return err }},
		{"Exists", methodBatchGet, iqkvs.OpExists, func() error { _, err := s.Exists(ctx, "k"); return err }},
		{"Set", methodCommit, iqkvs.OpSet, func() error { return s.Set(ctx, "k", []byte("v")) }},
		{"Delete", methodCommit, iqkvs.OpDelete, func() error { return s.Delete(ctx, "k") }},
		{"Create", methodCommit, iqkvs.OpCreate, func() error { _, err := s.Create(ctx, "new", []byte("v"), iqkvs.WriteOptions{}); return err }},
		{"ReplaceRead", methodBatchGet, iqkvs.OpReplace, func() error { _, err := s.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{}); return err }},
		{"IncrementRead", methodBatchGet, iqkvs.OpIncrement, func() error { _, err := s.Increment(ctx, "n", 1, 0); return err }},
		{"IncrementWrite", methodCommit, iqkvs.OpIncrement, func() error { _, err := s.Increment(ctx, "n", 1, 0); return err }},
		{"Ping", methodRunQuery, iqkvs.OpPing, func() error { return s.Ping(ctx) }},
		{"Len", methodAggregation, iqkvs.OpLen, func() error { _, err := s.Len(ctx); return err }},
		{"GetMany", methodBatchGet, iqkvs.OpGetMany, func() error { _, err := s.GetMany(ctx, []string{"k"}, nil); return err }},
		{"AtomicSetMany", methodCommit, iqkvs.OpSetMany, func() error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "a", Value: []byte("1")}})
		}},
		{"Scan", methodRunQuery, iqkvs.OpScan, func() error { return scan(iqkvs.ScanOptions{Unbounded: true}) }},
		{"ReverseScan", methodAggregation, iqkvs.OpScan, func() error {
			return scan(iqkvs.ScanOptions{Unbounded: true, Direction: iqkvs.Reverse})
		}},
		{"TxnBegin", methodBegin, iqkvs.OpTxn, func() error { return s.Txn(ctx, func(iqkvs.Tx) error { return nil }) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.inject(t, codes.PermissionDenied, tc.method, 1)
			op := opError(t, tc.run())
			if op.Operation != tc.op || op.Kind != iqkvs.KindInvalid || op.Ambiguous {
				t.Errorf("a refused %s returned %v %v ambiguous %v", tc.name, op.Operation, op.Kind, op.Ambiguous)
			}
		})
	}

	// A batch write the server refuses as a whole fails every item it
	// carried, at the item's position, alongside the item refused before it
	// was sent.
	t.Run("SetManyWhole", func(t *testing.T) {
		f.inject(t, codes.PermissionDenied, methodBatchWrite, 1)
		long := strings.Repeat("k", 1125)
		err := s.SetMany(ctx, []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: long, Value: []byte("2")}, {Key: "c", Value: []byte("3")}})
		var be *iqkvs.BatchError
		if !errors.As(err, &be) {
			t.Fatalf("a refused batch write returned %v, not a BatchError", err)
		}
		if !slices.Equal(be.Indexes, []int{0, 1, 2}) || be.Partial {
			t.Errorf("a refused batch write failed positions %v, partial %v; want all three and not partial", be.Indexes, be.Partial)
		}
		if op := opError(t, be.Err); op.Operation != iqkvs.OpSetMany || op.Kind != iqkvs.KindInvalid {
			t.Errorf("the first position of a refused batch write says %v", be.Err)
		}
	})
	t.Run("DeleteManyWhole", func(t *testing.T) {
		f.inject(t, codes.PermissionDenied, methodBatchWrite, 1)
		err := s.DeleteMany(ctx, []string{"a", "b", "a"})
		var be *iqkvs.BatchError
		if !errors.As(err, &be) || !slices.Equal(be.Indexes, []int{0, 1, 2}) {
			t.Fatalf("a refused batch delete returned %v", err)
		}
		if op := opError(t, be.Err); op.Operation != iqkvs.OpDeleteMany {
			t.Errorf("a refused batch delete names %v", op.Operation)
		}
	})
}

// A database that cannot be read for a reason other than its absence reports
// that reason from Open, a context already cancelled opens nothing, and a
// transient failure of a probe that decides a capability fails Open rather
// than demoting the capability for the store's life.
func TestOpenReportsWhatStoppedIt(t *testing.T) {
	cfg := config(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := firestore.Open(ctx, cfg); !errors.Is(err, context.Canceled) {
		t.Errorf("Open with a cancelled context returned %v", err)
	}

	// A refused Open closes the client it built, and with it the connection
	// it was handed, so each attempt has a connection of its own.
	open := func(code codes.Code, method string) error {
		f := newFaults(t)
		f.inject(t, code, method, 1)
		s, err := firestore.Open(t.Context(), firestore.Config{
			ProjectID: project, Collection: newCollection(),
			ClientOptions: []option.ClientOption{option.WithGRPCConn(f.conn), option.WithoutAuthentication()},
		})
		if err == nil {
			_ = s.Close()
		}
		return err
	}
	err := open(codes.PermissionDenied, methodRunQuery)
	if op := opError(t, err); op.Operation != iqkvs.OpOpen || op.Kind != iqkvs.KindInvalid {
		t.Errorf("Open over a database it may not read returned %v", err)
	}
	if errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a refused read was reported as a missing database: %v", err)
	}
	if op := opError(t, open(codes.Unavailable, methodAggregation)); op.Operation != iqkvs.OpOpen || op.Kind != iqkvs.KindNotAvailable {
		t.Errorf("Open whose length probe failed transiently returned %v, want it to fail as unavailable", op)
	}
}

// Append adds what Get returns to the buffer it is given, and leaves the buffer
// alone for a miss.
func TestAppendExtendsTheBuffer(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatal(err)
	}
	got, found, err := s.Append(ctx, "k", []byte("pre-"))
	if err != nil || !found || string(got) != "pre-value" {
		t.Errorf("Append returned %s, found %v, %v", valueDiff(got, []byte("pre-value")), found, err)
	}
	got, found, err = s.Append(ctx, "absent", []byte("pre-"))
	if err != nil || found || string(got) != "pre-" {
		t.Errorf("Append of a miss returned %s, found %v, %v", valueDiff(got, []byte("pre-")), found, err)
	}
}

// The escape hatches return the store's own client and the names its
// documents have.
func TestEscapeHatchesReturnTheClient(t *testing.T) {
	s := open(t)
	if s.Client() == nil {
		t.Fatal("Client returned nil")
	}
	if c, ok := s.Unwrap().(*vkit.Client); !ok || c != s.Client() {
		t.Errorf("Unwrap returned %T, not the store's client", s.Unwrap())
	}
	if !strings.HasPrefix(s.CollectionName(), "projects/"+project+"/databases/(default)/documents/t") {
		t.Errorf("CollectionName returned a name of %d bytes in the wrong place", len(s.CollectionName()))
	}
	name, err := s.DocumentName("")
	if err != nil || name != s.CollectionName()+"/k" {
		t.Errorf("the empty key's document name is %d bytes, %v", len(name), err)
	}
	if _, err := s.DocumentName(strings.Repeat("k", 1125)); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("DocumentName of a key too long returned %v", err)
	}
}

// A store with a logger says when it opens and when it closes, once each,
// and names the collection, never a key.
func TestLifecycleIsLogged(t *testing.T) {
	var buf bytes.Buffer
	cfg := config(t)
	cfg.Logger = slog.New(slog.NewTextHandler(&buf, nil))
	s, err := firestore.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set(t.Context(), "secret-key", []byte("secret-value")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	out := buf.String()
	if strings.Count(out, "opened a firestore store") != 1 || strings.Count(out, "closed a firestore store") != 1 {
		t.Error("the log does not say once each that the store opened and closed")
	}
	for _, want := range []string{"collection=" + cfg.Collection, "emulator=true", "reverse=offset", "exact_len=true"} {
		if !strings.Contains(out, want) {
			t.Errorf("the startup record does not say %s", want)
		}
	}
	if strings.Contains(out, "secret") {
		t.Error("a key or a value reached the log")
	}
}

// An iterator closed before it is exhausted stops, reports nothing further and
// no error, and carries each entry's version.
func TestIteratorClosedEarly(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatal(err)
	}
	if next := it.Next(ctx); !next || it.Key() != "a" || string(it.Value()) != "a" {
		t.Fatalf("the iterator advanced %v to the first key %v, with a value of %s", next, it.Key() == "a", valueDiff(it.Value(), []byte("a")))
	}
	vv, _, err := s.GetVersioned(ctx, "a")
	if err != nil || !it.Version().Equal(vv.Version) {
		t.Errorf("an entry's version is not the version GetVersioned reads: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Errorf("Close returned %v", err)
	}
	if it.Next(ctx) {
		t.Error("a closed iterator advanced")
	}
	if err := it.Err(); err != nil {
		t.Errorf("an iterator closed early reports %v", err)
	}
	if err := it.Close(); err != nil {
		t.Errorf("a second Close returned %v", err)
	}
}

// A key longer than the encoding holds, and a value larger than a document
// holds, are refused before a request is sent, by every operation that takes
// them, and later calls work.
func TestLimitsAreRefusedFirst(t *testing.T) {
	f := newFaults(t)
	s := f.openOver(t)
	ctx := t.Context()
	before := f.total()
	long := strings.Repeat("k", s.Descriptor().Limits.MaxKeyBytes+1)
	big := make([]byte, s.Descriptor().Limits.MaxValueBytes+1)
	for name, run := range map[string]func() error{
		"Get":         func() error { _, _, err := s.Get(ctx, long); return err },
		"Append":      func() error { _, _, err := s.Append(ctx, long, nil); return err },
		"Exists":      func() error { _, err := s.Exists(ctx, long); return err },
		"Set":         func() error { return s.Set(ctx, long, []byte("v")) },
		"SetTTL":      func() error { return s.SetTTL(ctx, long, []byte("v"), time.Minute) },
		"Delete":      func() error { return s.Delete(ctx, long) },
		"Create":      func() error { _, err := s.Create(ctx, long, []byte("v"), iqkvs.WriteOptions{}); return err },
		"Replace":     func() error { _, err := s.Replace(ctx, long, []byte("v"), iqkvs.WriteOptions{}); return err },
		"Increment":   func() error { _, err := s.Increment(ctx, long, 1, 0); return err },
		"Swap":        func() error { _, _, err := s.Swap(ctx, long, []byte("v"), iqkvs.WriteOptions{}); return err },
		"Touch":       func() error { _, err := s.Touch(ctx, long, time.Minute); return err },
		"Persist":     func() error { _, err := s.Persist(ctx, long); return err },
		"Expiration":  func() error { _, err := s.Expiration(ctx, long); return err },
		"GetAndTouch": func() error { _, _, err := s.GetAndTouch(ctx, long, time.Minute); return err },
		"Revision":    func() error { _, _, err := s.Revision(ctx, long); return err },
		"CompareAndSwap": func() error {
			_, _, err := s.CompareAndSwap(ctx, long, iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
			return err
		},
		"CompareAndDelete": func() error { _, err := s.CompareAndDelete(ctx, long, iqkvs.Version{}); return err },
		"CompareAndSwapValue": func() error {
			_, err := s.CompareAndSwapValue(ctx, long, []byte("v"), []byte("w"), iqkvs.WriteOptions{})
			return err
		},
		"GetMany": func() error {
			res, err := s.GetMany(ctx, []string{long}, nil)
			if err == nil && len(res) == 1 {
				err = res[0].Err
			}
			return err
		},
		"SetMany":          func() error { return s.SetMany(ctx, []iqkvs.SetItem{{Key: long, Value: []byte("v")}}) },
		"DeleteMany":       func() error { return s.DeleteMany(ctx, []string{long}) },
		"AtomicSetMany":    func() error { return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: long, Value: []byte("v")}}) },
		"AtomicDeleteMany": func() error { return s.AtomicDeleteMany(ctx, []string{long}) },
	} {
		if err := run(); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
			t.Errorf("%s of a key too long returned %v, want ErrKeyTooLarge", name, err)
		}
	}
	for name, run := range map[string]func() error{
		"Set":           func() error { return s.Set(ctx, "k", big) },
		"Create":        func() error { _, err := s.Create(ctx, "k", big, iqkvs.WriteOptions{}); return err },
		"AtomicSetMany": func() error { return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: big}}) },
	} {
		if err := run(); !errors.Is(err, iqkvs.ErrValueTooLarge) {
			t.Errorf("%s of a value too large returned %v, want ErrValueTooLarge", name, err)
		}
	}
	tooMany := make([]iqkvs.SetItem, 501)
	for i := range tooMany {
		tooMany[i] = iqkvs.SetItem{Key: strconv.Itoa(i), Value: []byte("v")}
	}
	if err := s.AtomicSetMany(ctx, tooMany); !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("an atomic batch of 501 returned %v, want ErrBatchTooLarge", err)
	}
	if n := f.total() - before; n != 0 {
		t.Errorf("the refused operations sent %d requests", n)
	}
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("a Set after the refusals returned %v", err)
	}
	if v, found, err := s.Get(ctx, "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a Get after the refusals returned %d bytes, %v, %v", len(v), found, err)
	}
}

// GetMany answers each key at its own position, duplicates included, each
// with a value of its own: a key too long carries its refusal, and the keys
// around it are read.
func TestGetManyRefusesOneKeyAndReadsTheRest(t *testing.T) {
	s := open(t)
	ctx := t.Context()
	if err := s.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetMany(ctx, []string{"a", strings.Repeat("k", 1125), "b", "a"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 {
		t.Fatalf("GetMany returned %d results for four keys", len(got))
	}
	if got[0].Err != nil || !got[0].Found || string(got[0].Value) != "1" {
		t.Errorf("the present key's result is %s", resultDiff(got[0], []byte("1")))
	}
	if !errors.Is(got[1].Err, iqkvs.ErrInvalidArgument) || got[1].Found {
		t.Errorf("the long key's result is %s", resultDiff(got[1], nil))
	}
	if got[2].Err != nil || got[2].Found {
		t.Errorf("the absent key's result is %s; a miss is not an error", resultDiff(got[2], nil))
	}
	if got[3].Err != nil || !got[3].Found || string(got[3].Value) != "1" {
		t.Errorf("the duplicate's result is %s", resultDiff(got[3], []byte("1")))
	}
	got[0].Value[0] = 'x'
	if string(got[3].Value) != "1" {
		t.Error("two results for one key share a value, so a caller changing one changes the other")
	}
}

// Keys reports a refused read as its one element, not as an empty store.
func TestKeysReportsARefusal(t *testing.T) {
	f := newFaults(t)
	s := f.openOver(t)
	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	f.inject(t, codes.PermissionDenied, methodRunQuery, 1)
	var keys []string
	var errs []error
	for k, err := range s.Keys(t.Context(), iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) != 0 || len(errs) != 1 {
		t.Fatalf("a refused key scan yielded %d keys and %d errors", len(keys), len(errs))
	}
	if op := opError(t, errs[0]); op.Operation != iqkvs.OpScan || op.Kind != iqkvs.KindInvalid {
		t.Errorf("a refused key scan reported %v", errs[0])
	}
}

// New opens the same store Open does, typed as a managed store.
func TestNewOpensAManagedStore(t *testing.T) {
	ms, err := firestore.New(t.Context(), config(t))
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(ms)
	if err := ms.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if v, found, err := ms.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a store from New read back %s, found %v, %v", valueDiff(v, []byte("v")), found, err)
	}
	if _, err := firestore.New(t.Context(), firestore.Config{}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("New with an empty configuration returned %v", err)
	}
}
