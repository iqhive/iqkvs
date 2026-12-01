package dynamodb_test

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/dynamodb"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestDriverReport runs the fifteen-item report over this driver against DynamoDB
// Local, the image dev/integration/compose.yml pins, and skips without it.
//
// The report it writes is the evidence of that run, committed with the
// checkpoint: make verify has no container, so this test skips there and the
// file stays as the integration run left it, with the commit it ran at in the
// checkpoint that committed it.
func TestDriverReport(t *testing.T) {
	c := local(t)
	clock := kvtest.NewClock()
	report := kvtest.DriverReport(t, kvtest.Subject{
		Name: "dynamodb",
		Tier: kvtest.Tier2,
		// A store that built its own client, because item 3 asks what Close
		// leaves behind, and the connections of a lent client are the
		// caller's by design; the borrowed case is the check below.
		Factory:     func(tb testing.TB) iqkvs.Store { return ownedStore(tb, clock.Now) },
		Borrowed:    borrowed(c),
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
		Connected:   true,
		Package:     ".",
		Doc:         "doc.go",
		Mapping:     "MAPPING.md",
		FuzzedElsewhere: []kvtest.FuzzedElsewhere{{
			Package: filepath.Join("..", "..", "dsn"),
			Target:  "FuzzParseNeverPanics",
			Covers:  "the shared connection-string parser this driver's generated grammar is read by",
		}},
		Construction: &kvtest.Construction{
			Valid: func(tb testing.TB) (iqkvs.Store, error) {
				return dynamodb.Open(context.Background(), dynamodb.Config{Table: newTable(tb, c), Client: c})
			},
			Invalid: []kvtest.InvalidConfig{
				{
					Name: "NoTable",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := dynamodb.Open(context.Background(), dynamodb.Config{Client: c})
						return storeOrNil(s), err
					},
				},
				{
					Name: "NoRegionOrClient",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := dynamodb.Open(context.Background(), dynamodb.Config{Table: "sessions"})
						return storeOrNil(s), err
					},
				},
				{
					Name: "EndpointNotHTTP",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := dynamodb.Open(context.Background(), dynamodb.Config{
							Table: "sessions", Region: "eu-west-1", Endpoint: "ftp://localhost:8000",
						})
						return storeOrNil(s), err
					},
				},
			},
			Render: func() string {
				return dynamodb.Config{
					Region: "eu-west-1", Table: "sessions",
					AWS: &aws.Config{
						Region:      "eu-west-1",
						Credentials: credentials.NewStaticCredentialsProvider("AKIDEXAMPLE", notesSecret, notesToken),
					},
				}.String()
			},
			Secrets: []string{notesSecret, notesToken},
			Printed: func(tb testing.TB) []kvtest.Printable { return printedValues(tb, c) },
			Logged: func(tb testing.TB, logger *slog.Logger) error {
				store, err := dynamodb.Open(tb.Context(), secretConfig(tb, c, logger))
				if err != nil {
					return err
				}
				return store.Close()
			},
		},
		// Item 9 is decided by reading the runnable example, which is
		// compiled and not run: running it needs a table in a region.
		Evidence:   exampleEvidence(),
		ReportPath: filepath.Join("testdata", "driver-report.txt"),
	})
	if report.Failed() {
		t.Error("the driver report failed an item")
	}
}

// storeOrNil keeps a typed nil pointer out of the interface.
func storeOrNil(s *dynamodb.Store) iqkvs.Store {
	if s == nil {
		return nil
	}
	return s
}

// ownedStore opens a store over a fresh table with a client the store builds
// from a lent SDK configuration, which leaves the HTTP transport the store's.
// The table is created through a client of this function's own, whose idle
// connections are closed before the store is opened, so that what the store
// leaves behind is all that item 3 counts.
func ownedStore(tb testing.TB, clock func() time.Time) iqkvs.Store {
	tb.Helper()
	addr := os.Getenv(addrVar)
	tr := awshttp.NewBuildableClient().GetTransport()
	admin := ddb.NewFromConfig(aws.Config{
		Region:      "local",
		Credentials: credentials.NewStaticCredentialsProvider("local", "local", ""),
		HTTPClient:  &http.Client{Transport: tr},
	}, func(o *ddb.Options) { o.BaseEndpoint = aws.String("http://" + addr) })
	table := newTable(tb, admin)
	tr.CloseIdleConnections()

	s, err := dynamodb.Open(context.Background(), dynamodb.Config{
		Table:    table,
		Endpoint: "http://" + addr,
		AWS: &aws.Config{
			Region:      "local",
			Credentials: credentials.NewStaticCredentialsProvider("local", "local", ""),
		},
		ConsistentRead: true,
		Clock:          clock,
	})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

// The credentials the printing checks look for. DynamoDB Local keys its data by
// the access key and checks no signature, so a store signing with these opens
// against it, and they are really in the store's configuration.
const (
	notesSecret = "driver-report-dynamodb-secret-access-key"
	notesToken  = "driver-report-dynamodb-session-token"
)

// secretConfig is a configuration over a fresh table on DynamoDB Local whose
// SDK configuration carries the credentials above.
func secretConfig(tb testing.TB, c *ddb.Client, logger *slog.Logger) dynamodb.Config {
	tb.Helper()
	return dynamodb.Config{
		Table:    newTable(tb, c),
		Endpoint: "http://" + os.Getenv(addrVar),
		AWS: &aws.Config{
			Region:      "local",
			Credentials: credentials.NewStaticCredentialsProvider("local", notesSecret, notesToken),
		},
		Logger: logger,
	}
}

// printedValues are the values this driver builds that somebody may print,
// each from a configuration carrying the credentials.
func printedValues(tb testing.TB, c *ddb.Client) []kvtest.Printable {
	tb.Helper()
	cfg := secretConfig(tb, c, nil)
	store, err := dynamodb.Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	// An error the store built itself, from a store holding the credentials.
	refusal := store.Set(tb.Context(), "", []byte("v"))
	if refusal == nil {
		tb.Fatal("a store accepted the empty key, so there is no error here to print")
	}
	return []kvtest.Printable{
		{Name: "TheStore", Value: store},
		{Name: "TheStoreInsideAnotherType", Value: kvtest.Hidden(store)},
		{Name: "TheConfiguration", Value: cfg},
		{Name: "APointerToTheConfiguration", Value: &cfg},
		{Name: "TheDescriptor", Value: store.Descriptor()},
		{Name: "AnErrorTheStoreReturns", Value: refusal},
		{Name: "AnErrorTheStoreReturnsInsideAnotherType", Value: kvtest.Hidden(refusal)},
		// The escape hatch, which hands a caller the SDK's own client, built
		// from the configuration carrying the credentials and printed after
		// it has signed requests with them.
		{Name: "TheClientTheEscapeHatchReturns", Value: store.Client()},
		{Name: "TheClientTheEscapeHatchReturnsInsideAnotherType", Value: kvtest.Hidden(store.Client())},
	}
}

// borrowed opens a store over a client the caller lends, and reports whether
// that client still works after the store is closed.
func borrowed(c *ddb.Client) func(testing.TB) (iqkvs.Store, func() bool) {
	return func(tb testing.TB) (iqkvs.Store, func() bool) {
		s, err := dynamodb.Open(context.Background(), dynamodb.Config{Table: newTable(tb, c), Client: c})
		if err != nil {
			tb.Fatalf("Open: %v", err)
		}
		return s, func() bool {
			_, err := c.ListTables(context.Background(), &ddb.ListTablesInput{Limit: aws.Int32(1)})
			return err == nil
		}
	}
}
