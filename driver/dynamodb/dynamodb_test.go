package dynamodb_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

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
