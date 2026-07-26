package dynamodbbench

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/integration"
	"github.com/iqhive/iqkvs/driver/dynamodb"
)

const armFraming = 16

type handle struct{ counts harness.RemoteCounts }

func (h *handle) charge(keyBytes, valueBytes int) {
	h.counts.Requests++
	h.counts.RoundTrips++
	h.counts.WireBytes += 2*armFraming + uint64(keyBytes) + uint64(valueBytes)
}

func (h *handle) Counts() harness.RemoteCounts { return h.counts }

var tables atomic.Int64

// client is an SDK client of the stack's DynamoDB Local.
func client(tb testing.TB) *ddb.Client {
	addr := integration.Address(tb, integration.DynamoDB)
	return ddb.NewFromConfig(aws.Config{
		Region:      "local",
		Credentials: credentials.NewStaticCredentialsProvider("local", "local", ""),
	}, func(o *ddb.Options) { o.BaseEndpoint = aws.String("http://" + addr) })
}

func createTable(ctx context.Context, c *ddb.Client, name string) error {
	_, err := c.CreateTable(ctx, &ddb.CreateTableInput{
		TableName:            aws.String(name),
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS}},
		BillingMode:          types.BillingModePayPerRequest,
	})
	return err
}

type rawArm struct {
	c     *ddb.Client
	table string
}

func (a *rawArm) Conn() harness.RemoteConn { return &rawConn{c: a.c, table: a.table} }
func (a *rawArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: 1}
}
func (a *rawArm) Close() error { return nil }

type rawConn struct {
	handle
	c     *ddb.Client
	table string
}

func key(k string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: k}}
}

func (c *rawConn) Get(ctx context.Context, k string) (int, bool, error) {
	out, err := c.c.GetItem(ctx, &ddb.GetItemInput{TableName: aws.String(c.table), Key: key(k), ConsistentRead: aws.Bool(true)})
	if err != nil {
		return 0, false, err
	}
	v, ok := out.Item["v"].(*types.AttributeValueMemberB)
	if !ok {
		c.charge(len(k), 0)
		return 0, false, nil
	}
	c.charge(len(k), len(v.Value))
	return len(v.Value), true, nil
}

func (c *rawConn) Set(ctx context.Context, k string, value []byte) error {
	item := key(k)
	item["v"] = &types.AttributeValueMemberB{Value: value}
	if _, err := c.c.PutItem(ctx, &ddb.PutItemInput{TableName: aws.String(c.table), Item: item}); err != nil {
		return err
	}
	c.charge(len(k), len(value))
	return nil
}

func (c *rawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	req := make([]map[string]types.AttributeValue, len(keys))
	kb := 0
	for i, k := range keys {
		req[i] = key(k)
		kb += len(k)
	}
	out, err := c.c.BatchGetItem(ctx, &ddb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
		c.table: {Keys: req, ConsistentRead: aws.Bool(true)},
	}})
	if err != nil {
		return 0, 0, err
	}
	if n := len(out.UnprocessedKeys[c.table].Keys); n > 0 {
		return 0, 0, fmt.Errorf("the raw arm's batch left %d keys unprocessed", n)
	}
	var found, bytes int
	for _, item := range out.Responses[c.table] {
		if v, ok := item["v"].(*types.AttributeValueMemberB); ok {
			found++
			bytes += len(v.Value)
		}
	}
	c.charge(kb, bytes)
	return found, bytes, nil
}

func (c *rawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

type adapterArm struct{ store *dynamodb.Store }

func (a *adapterArm) Conn() harness.RemoteConn { return &adapterConn{store: a.store} }
func (a *adapterArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: 1}
}
func (a *adapterArm) Close() error { return a.store.Close() }

type adapterConn struct {
	handle
	store   *dynamodb.Store
	results []iqkvs.GetResult
}

func (c *adapterConn) Get(ctx context.Context, k string) (int, bool, error) {
	v, found, err := c.store.Get(ctx, k)
	if err != nil {
		return 0, false, err
	}
	c.charge(len(k), len(v))
	return len(v), found, nil
}

func (c *adapterConn) Set(ctx context.Context, k string, value []byte) error {
	if err := c.store.Set(ctx, k, value); err != nil {
		return err
	}
	c.charge(len(k), len(value))
	return nil
}

func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	var err error
	c.results, err = c.store.GetMany(ctx, keys, c.results[:0])
	if err != nil {
		return 0, 0, err
	}
	var found, bytes, kb int
	for _, r := range c.results {
		kb += len(r.Key)
		if r.Err != nil {
			return 0, 0, r.Err
		}
		if r.Found {
			found++
			bytes += len(r.Value)
		}
	}
	c.charge(kb, bytes)
	return found, bytes, nil
}

func (c *adapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// fixture creates a table for each arm in the stack's DynamoDB Local, deleted
// when the benchmark ends.
func fixture(tb testing.TB) harness.RemoteFixture {
	c := client(tb)
	n := tables.Add(1)
	raw := fmt.Sprintf("bench-raw-%d-%d", os.Getpid(), n)
	adapter := fmt.Sprintf("bench-adapter-%d-%d", os.Getpid(), n)
	ctx := context.Background()
	for _, t := range []string{raw, adapter} {
		if err := createTable(ctx, c, t); err != nil {
			tb.Fatalf("creating a table: %v", err)
		}
		name := t
		tb.Cleanup(func() { _, _ = c.DeleteTable(context.Background(), &ddb.DeleteTableInput{TableName: aws.String(name)}) })
	}
	return harness.RemoteFixture{
		Raw: func(context.Context) (harness.RemoteClient, error) { return &rawArm{c: c, table: raw}, nil },
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			s, err := dynamodb.Open(ctx, dynamodb.Config{Table: adapter, Client: c, ConsistentRead: true})
			if err != nil {
				return nil, err
			}
			return &adapterArm{store: s}, nil
		},
		Seam: harness.RemoteSeam{ConnectionsMayDiffer: true},
	}
}
