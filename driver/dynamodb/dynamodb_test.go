package dynamodb_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/dynamodb"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// addrVar names DynamoDB Local's host:port, supplied by the test environment
// from the compose file's published port.
const addrVar = "IQKVS_DYNAMODB_ADDR"

var tables atomic.Int64

// local returns a client of DynamoDB Local, or skips.
func local(t testing.TB) *ddb.Client {
	t.Helper()
	addr := os.Getenv(addrVar)
	if os.Getenv("IQKVS_IT") == "" || addr == "" {
		t.Skipf("set IQKVS_IT=1 and %s to DynamoDB Local's address to run against it", addrVar)
	}
	endpoint := "http://" + addr
	cfg := aws.Config{
		Region:      "local",
		Credentials: credentials.NewStaticCredentialsProvider("local", "local", ""),
	}
	return ddb.NewFromConfig(cfg, func(o *ddb.Options) { o.BaseEndpoint = aws.String(endpoint) })
}

// newTable creates a table in the default schema, deleted when the test ends.
func newTable(t testing.TB, c *ddb.Client) string {
	t.Helper()
	name := fmt.Sprintf("iqkvs-%d-%d", os.Getpid(), tables.Add(1))
	ctx := context.Background()
	_, err := c.CreateTable(ctx, &ddb.CreateTableInput{
		TableName:            aws.String(name),
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS}},
		BillingMode:          types.BillingModePayPerRequest,
	})
	if err != nil {
		t.Fatalf("creating table: %v", err)
	}
	t.Cleanup(func() { _, _ = c.DeleteTable(context.Background(), &ddb.DeleteTableInput{TableName: aws.String(name)}) })
	return name
}

func open(t testing.TB, clock func() time.Time) *dynamodb.Store {
	t.Helper()
	c := local(t)
	s, err := dynamodb.Open(context.Background(), dynamodb.Config{
		Table: newTable(t, c), Client: c, ConsistentRead: true, Clock: clock,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestConformance(t *testing.T) {
	local(t)
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t, clock.Now) }, kvtest.WithClock(clock))
}

func TestConformanceNested(t *testing.T) {
	local(t)
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Prefix":           func(s iqkvs.Store) iqkvs.Store { return namespace.Prefix(s, "nested") },
		"Emulate":          func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixAndEmulate": func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(namespace.Prefix(s, "nested")) },
		"Faulty":           func(s iqkvs.Store) iqkvs.Store { return kvtest.NewFaulty(s, kvtest.FaultConfig{Seed: 1}) },
	} {
		t.Run(name, func(t *testing.T) {
			clock := kvtest.NewClock()
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return wrap(open(t, clock.Now)) }, kvtest.WithClock(clock))
		})
	}
}

func TestMappingDocumentMatchesTheStore(t *testing.T) {
	m := kvtest.CheckMapping(t, open(t, nil), "MAPPING.md")
	if m.Tier != kvtest.Tier2 {
		t.Errorf("the document claims %v and this driver is Tier 2", m.Tier)
	}
}

// Construction creates nothing, and a table in another schema is refused.
func TestOpenCreatesNothingAndChecksTheSchema(t *testing.T) {
	c := local(t)
	if _, err := dynamodb.Open(t.Context(), dynamodb.Config{Table: "never-created", Client: c}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("opening a missing table returned %v", err)
	}
	name := fmt.Sprintf("iqkvs-other-%d", os.Getpid())
	if _, err := c.CreateTable(t.Context(), &ddb.CreateTableInput{
		TableName:            aws.String(name),
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash}},
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeS}},
		BillingMode:          types.BillingModePayPerRequest,
	}); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = c.DeleteTable(context.Background(), &ddb.DeleteTableInput{TableName: aws.String(name)}) }()
	if _, err := dynamodb.Open(t.Context(), dynamodb.Config{Table: name, Client: c}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("opening a table in another schema returned %v", err)
	}
}

// The descriptor follows ConsistentRead, which a caller sets and a server
// cannot report.
func TestConsistencyFollowsTheConfiguration(t *testing.T) {
	c := local(t)
	table := newTable(t, c)
	for _, consistent := range []bool{false, true} {
		s, err := dynamodb.Open(t.Context(), dynamodb.Config{Table: table, Client: c, ConsistentRead: consistent})
		if err != nil {
			t.Fatal(err)
		}
		want := iqkvs.Eventual
		if consistent {
			want = iqkvs.Linearizable
		}
		if got := s.Descriptor().Consistency; got != want {
			t.Errorf("ConsistentRead=%v gave %v", consistent, got)
		}
	}
}

func TestConnectionStrings(t *testing.T) {
	cfg, err := dynamodb.ConfigFromDSN(mustParse(t, "dynamodb://eu-west-1/sessions?consistent=true&endpoint=http%3A%2F%2Flocalhost%3A8000"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Region != "eu-west-1" || cfg.Table != "sessions" || !cfg.ConsistentRead || cfg.Endpoint != "http://localhost:8000" {
		t.Errorf("the string read as %+v", cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("a valid configuration was refused: %v", err)
	}
	for _, bad := range []string{
		"dynamodb://eu-west-1/",
		"dynamodb://eu-west-1/ab",
		"dynamodb://eu-west-1/t?endpoint=ftp%3A%2F%2Fx",
		"dynamodb://eu-west-1/sessions?endpoint=http%3A%2F%2Fuser%3Apass%40localhost",
	} {
		c, err := dynamodb.ConfigFromDSN(mustParse(t, bad))
		if err == nil {
			err = c.Validate()
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v", bad, err)
		}
	}
}

func mustParse(t *testing.T, raw string) dsn.URL {
	t.Helper()
	u, err := dsn.Parse(raw)
	if err != nil {
		t.Fatalf("parsing %s: %v", raw, err)
	}
	return u
}

// secretKey is the key the refusal tests use. The fake service quotes it in
// every refusal's message, as a validation message can quote a request, so
// a test can tell whether the message reached the error text.
const secretKey = "secret-key"

// request is one request the fake service received: the operation the
// target header names and the decoded body, and what checking its signature
// needs, which is the request as it arrived.
type request struct {
	op   string
	body map[string]any

	method, host, uri string
	header            http.Header
	raw               []byte
}

// fakeService is an HTTP server speaking DynamoDB's JSON protocol. It
// describes a table in the default schema with time to live on exp, and
// answers every other operation with what answer returns for it.
type fakeService struct {
	srv *httptest.Server

	mu       sync.Mutex
	answer   func(op string, body map[string]any) (int, string)
	requests []request
	describe func() (int, string)
}

const (
	tableDescription = `{"Table":{"TableName":"items","TableStatus":"ACTIVE",` +
		`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],` +
		`"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}}`
	ttlDescription = `{"TimeToLiveDescription":{"TimeToLiveStatus":"ENABLED","AttributeName":"exp"}}`
)

func newFakeService(t *testing.T) *fakeService {
	t.Helper()
	f := &fakeService{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "DynamoDB_20120810.")
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		f.mu.Lock()
		f.requests = append(f.requests, request{
			op: op, body: body,
			method: r.Method, host: r.Host, uri: r.URL.RequestURI(), header: r.Header.Clone(), raw: raw,
		})
		answer, describe := f.answer, f.describe
		f.mu.Unlock()

		code, out := http.StatusOK, "{}"
		switch {
		case op == "DescribeTable" && describe != nil:
			code, out = describe()
		case op == "DescribeTable":
			out = tableDescription
		case op == "DescribeTimeToLive":
			out = ttlDescription
		case answer != nil:
			code, out = answer(op, body)
		}
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(out))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeService) set(answer func(op string, body map[string]any) (int, string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer, f.requests, f.describe = answer, nil, nil
}

// refuse makes every operation but DescribeTimeToLive, DescribeTable
// included, fail with the error code given and a message that quotes the
// secret key.
func (f *fakeService) refuse(status int, code string) {
	body := fmt.Sprintf(`{"__type":"com.amazonaws.dynamodb.v20120810#%s","message":"refused the item %s"}`, code, secretKey)
	f.set(func(string, map[string]any) (int, string) { return status, body })
	f.mu.Lock()
	defer f.mu.Unlock()
	f.describe = func() (int, string) { return status, body }
}

func (f *fakeService) seen() []request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests)
}

func (f *fakeService) ops() []string {
	seen := f.seen()
	out := make([]string, 0, len(seen))
	for _, r := range seen {
		out = append(out, r.op)
	}
	return out
}

// config is a configuration for the fake service, with the SDK's retries
// off, so that each refusal is the one the driver sees.
func (f *fakeService) config() dynamodb.Config {
	return dynamodb.Config{
		Table:    "items",
		Endpoint: f.srv.URL,
		AWS: &aws.Config{
			Region:      "local",
			Credentials: credentials.NewStaticCredentialsProvider("id", "secret", ""),
			Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
		},
		ConsistentRead: true,
	}
}

func (f *fakeService) open(t *testing.T, adjust ...func(*dynamodb.Config)) *dynamodb.Store {
	t.Helper()
	cfg := f.config()
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := dynamodb.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// valueDiff describes a value read back against the one expected by their
// lengths and whether they are equal, so that a failure message carries no
// value.
func valueDiff(got, want []byte) string {
	return fmt.Sprintf("%d bytes (want %d, equal %v)", len(got), len(want), bytes.Equal(got, want))
}

// listDiff describes a list of keys, or of entries, against the one expected
// by their lengths and the first position at which they differ, so that a
// failure message carries no key and no value.
func listDiff(got, want []string) string {
	i := 0
	for i < len(got) && i < len(want) && got[i] == want[i] {
		i++
	}
	if i == len(got) && i == len(want) {
		return fmt.Sprintf("the %d entries wanted", i)
	}
	return fmt.Sprintf("%d entries (want %d, the first difference at position %d)", len(got), len(want), i)
}

// resultDiff describes one result of GetMany without its key or its value.
func resultDiff(r iqkvs.GetResult, want []byte) string {
	return fmt.Sprintf("found %v, %s, error %v", r.Found, valueDiff(r.Value, want), r.Err)
}

func opError(t *testing.T, err error) *iqkvs.OpError {
	t.Helper()
	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		t.Fatalf("got %v, not an OpError", err)
	}
	return op
}

type call struct {
	name  string
	op    iqkvs.Operation
	write bool
	run   func(ctx context.Context, s *dynamodb.Store) error
}

func calls() []call {
	version := iqkvs.Version{Driver: "dynamodb", Token: make([]byte, 16)}
	return []call{
		{"Get", iqkvs.OpGet, false, func(ctx context.Context, s *dynamodb.Store) error {
			_, _, err := s.Get(ctx, secretKey)
			return err
		}},
		{"Exists", iqkvs.OpExists, false, func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.Exists(ctx, secretKey)
			return err
		}},
		{"Expiration", iqkvs.OpExpiration, false, func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.Expiration(ctx, secretKey)
			return err
		}},
		{"Increment", iqkvs.OpIncrement, false, func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.Increment(ctx, secretKey, 1, 0)
			return err
		}},
		{"Set", iqkvs.OpSet, true, func(ctx context.Context, s *dynamodb.Store) error {
			return s.Set(ctx, secretKey, []byte("v"))
		}},
		{"Delete", iqkvs.OpDelete, true, func(ctx context.Context, s *dynamodb.Store) error {
			return s.Delete(ctx, secretKey)
		}},
		{"Create", iqkvs.OpCreate, true, func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.Create(ctx, secretKey, []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"CompareAndDelete", iqkvs.OpCompareAndDelete, true, func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.CompareAndDelete(ctx, secretKey, version)
			return err
		}},
		{"Ping", iqkvs.OpPing, false, func(ctx context.Context, s *dynamodb.Store) error {
			return s.Ping(ctx)
		}},
		{"GetMany", iqkvs.OpGetMany, false, func(ctx context.Context, s *dynamodb.Store) error {
			_, err := s.GetMany(ctx, []string{secretKey}, nil)
			return err
		}},
		{"SetMany", iqkvs.OpSetMany, true, func(ctx context.Context, s *dynamodb.Store) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: secretKey, Value: []byte("v")}})
		}},
		{"DeleteMany", iqkvs.OpDeleteMany, true, func(ctx context.Context, s *dynamodb.Store) error {
			return s.DeleteMany(ctx, []string{secretKey})
		}},
		{"AtomicSetMany", iqkvs.OpSetMany, true, func(ctx context.Context, s *dynamodb.Store) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: secretKey, Value: []byte("v")}})
		}},
		{"Scan", iqkvs.OpScan, false, func(ctx context.Context, s *dynamodb.Store) error {
			for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
		{"Keys", iqkvs.OpScan, false, func(ctx context.Context, s *dynamodb.Store) error {
			for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
	}
}

// Every refusal the service can answer with reaches the caller as the
// operation's own error, classified by its code, with the service's message,
// which can quote the key, left out of the error text.
func TestServiceRefusalsAreClassified(t *testing.T) {
	f := newFakeService(t)
	s := f.open(t)
	for _, tc := range []struct {
		status int
		code   string
		kind   iqkvs.ErrorKind
		retry  iqkvs.RetryClass
		// unavailable is a failure after which a write may have been
		// applied, so a write refused with it is ambiguous.
		unavailable bool
	}{
		{400, "ProvisionedThroughputExceededException", iqkvs.KindCapacity, iqkvs.RetryBackoff, false},
		{400, "ThrottlingException", iqkvs.KindCapacity, iqkvs.RetryBackoff, false},
		{400, "TransactionConflictException", iqkvs.KindConflict, iqkvs.RetryBackoff, false},
		{400, "ValidationException", iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{400, "AccessDeniedException", iqkvs.KindInvalid, iqkvs.RetryNever, false},
		{500, "InternalServerError", iqkvs.KindNotAvailable, iqkvs.RetryBackoff, true},
		{400, "SomethingNewException", iqkvs.KindUnknown, iqkvs.RetryNever, false},
	} {
		for _, c := range calls() {
			t.Run(tc.code+"/"+c.name, func(t *testing.T) {
				f.refuse(tc.status, tc.code)
				err := c.run(t.Context(), s)
				if err != nil && strings.Contains(err.Error(), secretKey) {
					t.Errorf("the service's message reached the %d-byte error text of a refused %s", len(err.Error()), c.name)
				}
				op := opError(t, err)
				if op.Operation != c.op {
					t.Errorf("the error names %v, want %v", op.Operation, c.op)
				}
				retry, ambiguous := tc.retry, false
				if tc.unavailable && c.write {
					retry, ambiguous = iqkvs.RetryUnsafe, true
				}
				if op.Kind != tc.kind || op.Retry != retry || op.Ambiguous != ambiguous {
					t.Errorf("refused with %s: %v, %v, ambiguous %v; want %v, %v, ambiguous %v",
						tc.code, op.Kind, op.Retry, op.Ambiguous, tc.kind, retry, ambiguous)
				}
			})
		}
	}
}

const conditionFailed = `{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","message":"The conditional request failed"}`

// A write that loses every race gives up after CASAttempts rounds with a
// conflict, and makes no more rounds than that: two conditional writes a
// round for Set, a read and a write a round for Increment.
func TestLoopsGiveUpAfterCASAttempts(t *testing.T) {
	f := newFakeService(t)
	s := f.open(t, func(c *dynamodb.Config) { c.CASAttempts = 3 })
	f.set(func(op string, _ map[string]any) (int, string) {
		if op == "GetItem" {
			return 200, `{"Item":{"pk":{"S":"k"},"v":{"B":"Nw=="},"ver":{"N":"4"},"life":{"N":"9"}}}`
		}
		return 400, conditionFailed
	})

	// Set tries the write for a live or absent key, then the one for a
	// lapsed key, and both are refused every time.
	err := s.Set(t.Context(), "k", []byte("v"))
	if !errors.Is(err, iqkvs.ErrConflict) || opError(t, err).Kind != iqkvs.KindConflict {
		t.Fatalf("a Set that lost every race returned %v", err)
	}
	if n := strings.Count(strings.Join(f.ops(), ","), "UpdateItem"); n != 6 {
		t.Errorf("Set made %d conditional writes, want two for each of 3 attempts", n)
	}

	f.set(f.answer)
	_, err = s.Increment(t.Context(), "k", 1, 0)
	if !errors.Is(err, iqkvs.ErrConflict) || opError(t, err).Operation != iqkvs.OpIncrement {
		t.Fatalf("an Increment that lost every race returned %v", err)
	}
	if got := f.ops(); !slices.Equal(got, []string{"GetItem", "UpdateItem", "GetItem", "UpdateItem", "GetItem", "UpdateItem"}) {
		t.Errorf("Increment asked %v, want a read and a write for each of 3 attempts", got)
	}
}

// A conditional write whose condition fails is an outcome, not an error, and
// a version this driver did not produce is refused before any request.
func TestConditionsThatFailAreOutcomes(t *testing.T) {
	f := newFakeService(t)
	s := f.open(t)
	f.set(func(string, map[string]any) (int, string) { return 400, conditionFailed })
	ctx := t.Context()
	if ok, err := s.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{TTL: time.Hour}); ok || err != nil {
		t.Errorf("a Create whose condition failed returned %v, %v", ok, err)
	}
	if ok, _, err := s.CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("a CompareAndSwap from absent whose condition failed returned %v, %v", ok, err)
	}
	version := iqkvs.Version{Driver: "dynamodb", Token: make([]byte, 16)}
	if ok, err := s.CompareAndDelete(ctx, "k", version); ok || err != nil {
		t.Errorf("a CompareAndDelete whose condition failed returned %v, %v", ok, err)
	}

	// The Create asked for an expiry, and the write carried it.
	var sawExpiry bool
	for _, r := range f.seen() {
		if r.op != "UpdateItem" {
			continue
		}
		if values, ok := r.body["ExpressionAttributeValues"].(map[string]any); ok && values[":exp"] != nil {
			sawExpiry = true
		}
	}
	if !sawExpiry {
		t.Error("a Create with an expiry sent no expiry")
	}

	f.set(nil)
	if ok, err := s.CompareAndDelete(ctx, "k", iqkvs.Version{}); ok || err != nil {
		t.Errorf("a CompareAndDelete of the zero version returned %v, %v", ok, err)
	}
	foreign := iqkvs.Version{Driver: "redis", Token: []byte{1}}
	if _, err := s.CompareAndDelete(ctx, "k", foreign); !errors.Is(err, iqkvs.ErrInvalidVersion) {
		t.Errorf("a CompareAndDelete with another driver's version returned %v", err)
	}
	if len(f.seen()) != 0 {
		t.Errorf("the refusals before any request sent %v", f.ops())
	}
}

// An item the service accepted a batch for and did not process fails at its
// own position, as a capacity failure; the items around it succeed.
func TestUnprocessedItemsFailAtTheirPositions(t *testing.T) {
	f := newFakeService(t)
	s := f.open(t)
	f.set(func(op string, _ map[string]any) (int, string) {
		switch op {
		case "BatchGetItem":
			return 200, `{"Responses":{"items":[{"pk":{"S":"a"},"v":{"B":"MQ=="}}]},` +
				`"UnprocessedKeys":{"items":{"Keys":[{"pk":{"S":"b"}}]}}}`
		case "BatchWriteItem":
			return 200, `{"UnprocessedItems":{"items":[{"PutRequest":{"Item":{"pk":{"S":"b"},"v":{"B":"Mg=="}}}}]}}`
		}
		return 400, `{"__type":"com.amazonaws.dynamodb.v20120810#ValidationException"}`
	})
	ctx := t.Context()
	got, err := s.GetMany(ctx, []string{"a", "b", "c"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !got[0].Found || string(got[0].Value) != "1" || got[0].Err != nil {
		t.Errorf("the processed key's result is %s", resultDiff(got[0], []byte("1")))
	}
	if !errors.Is(got[1].Err, iqkvs.ErrUnavailable) || opError(t, got[1].Err).Kind != iqkvs.KindCapacity {
		t.Errorf("the unprocessed key's result is %s", resultDiff(got[1], nil))
	}
	if got[2].Found || got[2].Err != nil {
		t.Errorf("the absent key's result is %s; a miss is not an error", resultDiff(got[2], nil))
	}

	err = s.SetMany(ctx, []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2"), TTL: time.Hour}})
	var be *iqkvs.BatchError
	if !errors.As(err, &be) || !slices.Equal(be.Indexes, []int{1}) || !be.Partial {
		t.Fatalf("a batch with one unprocessed item returned %v", err)
	}
	if !errors.Is(be.Err, iqkvs.ErrUnavailable) {
		t.Errorf("the unprocessed item's error is %v", be.Err)
	}
	// The item with an expiry carried one.
	last := f.seen()[len(f.seen())-1]
	if !strings.Contains(fmt.Sprint(last.body), "exp:map[N:") {
		t.Errorf("a batch item with an expiry was sent without one: %v", last.op)
	}
}

// A scan reads the table a page at a time, starting each page after the last
// key of the one before, and skips an item that has lapsed.
func TestScanFollowsTheLastEvaluatedKey(t *testing.T) {
	f := newFakeService(t)
	s := f.open(t)
	f.set(func(op string, body map[string]any) (int, string) {
		if _, resumed := body["ExclusiveStartKey"]; !resumed {
			return 200, `{"Items":[{"pk":{"S":"a"},"v":{"B":"MQ=="}},{"pk":{"S":"gone"},"v":{"B":"MQ=="},"exp":{"N":"1"}}],` +
				`"LastEvaluatedKey":{"pk":{"S":"gone"}}}`
		}
		return 200, `{"Items":[{"pk":{"S":"b"},"v":{"B":"Mg=="}}]}`
	})
	var keys []string
	it, err := s.NewIterator(t.Context(), iqkvs.ScanOptions{Unbounded: true, Values: true})
	if err != nil {
		t.Fatal(err)
	}
	for it.Next(t.Context()) {
		keys = append(keys, it.Key()+"="+string(it.Value()))
		if it.Version().IsZero() {
			t.Errorf("entry %d carries no version", len(keys)-1)
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(keys, []string{"a=1", "b=2"}) {
		t.Errorf("the scan returned %s; want a and b with their values, and not the lapsed item", listDiff(keys, []string{"a=1", "b=2"}))
	}
	reqs := f.seen()
	if len(reqs) != 2 || fmt.Sprint(reqs[1].body["ExclusiveStartKey"]) != "map[pk:map[S:gone]]" {
		t.Errorf("the scan's second page did not start after the first: it sent %v", f.ops())
	}

	// An iterator closed early stops and reports nothing.
	it, err = s.NewIterator(t.Context(), iqkvs.ScanOptions{Unbounded: true})
	if err != nil {
		t.Fatal(err)
	}
	if !it.Next(t.Context()) {
		t.Fatal("the iterator yielded nothing")
	}
	if err := it.Close(); err != nil || it.Next(t.Context()) || it.Err() != nil {
		t.Errorf("an iterator closed early returned %v, advanced, or reported %v", err, it.Err())
	}
}

// Open reports what stopped it: a table it may not describe, and a context
// already cancelled, which sends nothing.
func TestOpenReportsWhatStoppedIt(t *testing.T) {
	f := newFakeService(t)
	f.refuse(400, "AccessDeniedException")
	_, err := dynamodb.Open(t.Context(), f.config())
	if op := opError(t, err); op.Operation != iqkvs.OpOpen || op.Kind != iqkvs.KindInvalid {
		t.Errorf("Open over a table it may not describe returned %v", err)
	}
	if errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a refused description was reported as a missing table: %v", err)
	}

	f.set(nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := dynamodb.Open(ctx, f.config()); !errors.Is(err, context.Canceled) {
		t.Errorf("Open with a cancelled context returned %v", err)
	}
	if len(f.seen()) != 0 {
		t.Errorf("Open with a cancelled context sent %v", f.ops())
	}
}

// A store with a logger says when it opens, with whether time to live is on,
// and when it closes; the descriptor follows the table's time to live and
// the name; New opens the same store; the escape hatches return the client.
func TestLifecycleAndDescriptor(t *testing.T) {
	f := newFakeService(t)
	var buf bytes.Buffer
	cfg := f.config()
	cfg.Logger = slog.New(slog.NewTextHandler(&buf, nil))
	cfg.Name = "orders"
	cfg.ConsistentRead = false
	ms, err := dynamodb.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := ms.(*dynamodb.Store)
	d := s.Descriptor()
	if d.Implementation != "orders: dynamodb (items)" {
		t.Errorf("the implementation is %q", d.Implementation)
	}
	if d.Consistency != iqkvs.Eventual {
		t.Errorf("a store without ConsistentRead describes its reads as %v", d.Consistency)
	}
	if strings.Contains(strings.Join(d.Notes, "\n"), "never physically removed") {
		t.Error("a table whose time to live names exp is described as never removing lapsed items")
	}
	if c, ok := s.Unwrap().(*ddb.Client); !ok || c != s.Client() || c == nil {
		t.Errorf("Unwrap returned %T, not the store's client", s.Unwrap())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "opened a dynamodb store") || !strings.Contains(out, "ttl_enabled=true") ||
		!strings.Contains(out, "closed a dynamodb store") {
		t.Errorf("the log does not say the store opened with time to live and closed:\n%s", out)
	}
}

// Every option a connection string carries reaches the configuration, and a
// value that is not of the option's type, or out of range, is refused.
func TestConnectionStringOptions(t *testing.T) {
	cfg, err := dynamodb.ConfigFromDSN(mustParse(t, "dynamodb://eu-west-1/items?endpoint=http://localhost:8000"+
		"&consistent=true&casattempts=7&name=orders"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Region != "eu-west-1" || cfg.Table != "items" || cfg.Endpoint != "http://localhost:8000" ||
		!cfg.ConsistentRead || cfg.CASAttempts != 7 || cfg.Name != "orders" {
		t.Errorf("the connection string gave %+v", cfg)
	}
	for _, bad := range []string{"consistent=perhaps", "casattempts=many", "casattempts=10001", "casattempts=-1"} {
		u := mustParse(t, "dynamodb://eu-west-1/items?"+bad)
		cfg, err := dynamodb.ConfigFromDSN(u)
		if err == nil {
			err = cfg.Validate()
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v, want ErrInvalidArgument", bad, err)
		}
		if st, err := dynamodb.OpenDSN(t.Context(), u); err == nil {
			_ = iqkvs.Close(st)
			t.Errorf("OpenDSN opened a store from %s", bad)
		}
	}

	f := newFakeService(t)
	r := dsn.NewRegistry()
	if err := dynamodb.Register(r); err != nil {
		t.Fatal(err)
	}
	st, err := r.Open(t.Context(), "dynamodb://local/items?endpoint="+f.srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer iqkvs.Close(st)
	f.set(func(string, map[string]any) (int, string) { return 200, `{"Item":{"pk":{"S":"k"},"v":{"B":"dg=="}}}` })
	if v, found, err := st.Get(t.Context(), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a store from the registry read %s, found %v, %v", valueDiff(v, []byte("v")), found, err)
	}
	if got := f.seen(); len(got) != 1 || got[0].op != "GetItem" || got[0].body["TableName"] != "items" {
		t.Errorf("the read sent %v, the first naming the table %v", f.ops(), len(got) > 0 && got[0].body["TableName"] == "items")
	}
}
