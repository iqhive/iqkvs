package bigtablebench

import (
	"context"
	"sync/atomic"
	"testing"

	bt "cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/bttest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/bigtable"
)

// The names bttest serves the cells under, and the incumbent's column.
const (
	project   = "iqkvs-bench"
	instance  = "overhead"
	family    = bigtable.DefaultFamily
	qualifier = bigtable.DefaultQualifier
)

// armFraming is what the byte model charges one message for its framing, in
// each direction. It is the model the etcd cells use, for the reason they
// give: the figure is charged, not observed, and it is equal on both arms of
// a cell whenever the two arms made the same requests.
const armFraming = 16

// tallyKey is the context key a handle's counter travels under.
type tallyKey struct{}

// rpcTally is what one handle has counted at the transport.
type rpcTally struct{ requests atomic.Uint64 }

// seam is the statistics handler both arms' connections are built with. It
// counts the connections the arm dialled and, for whichever handle's tally a
// call's context carries, the requests it made.
type seam struct{ conns atomic.Uint64 }

func (s *seam) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

func (s *seam) HandleConn(_ context.Context, cs stats.ConnStats) {
	if _, ok := cs.(*stats.ConnBegin); ok {
		s.conns.Add(1)
	}
}

func (s *seam) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (s *seam) HandleRPC(ctx context.Context, rs stats.RPCStats) {
	if _, ok := rs.(*stats.Begin); !ok {
		return
	}
	if tally, ok := ctx.Value(tallyKey{}).(*rpcTally); ok {
		tally.requests.Add(1)
	}
}

// dial opens one connection to the server with the seam on it, and the
// client over it. The client is the incumbent's, with its telemetry off,
// which is what the driver does too.
func dial(ctx context.Context, addr string, s *seam) (*bt.Client, *grpc.ClientConn, error) {
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(s))
	if err != nil {
		return nil, nil, err
	}
	client, err := bt.NewClientWithConfig(ctx, project, instance,
		bt.ClientConfig{MetricsProvider: bt.NoopMetricsProvider{}}, option.WithGRPCConn(conn))
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return client, conn, nil
}

// handle is what both arms' per-goroutine handles share: the tally and the
// accounting.
type handle struct {
	tally  *rpcTally
	counts harness.RemoteCounts
}

func (h *handle) attach(ctx context.Context) context.Context {
	return context.WithValue(ctx, tallyKey{}, h.tally)
}

func (h *handle) begin() uint64 { return h.tally.requests.Load() }

// charge records one call: the requests the transport saw, each waited for in
// turn, and the byte model.
func (h *handle) charge(before uint64, keyBytes, valueBytes int) {
	requests := h.tally.requests.Load() - before
	h.counts.Requests += requests
	h.counts.RoundTrips += requests
	h.counts.WireBytes += requests*2*armFraming + uint64(keyBytes) + uint64(valueBytes)
}

func (h *handle) Counts() harness.RemoteCounts { return h.counts }

// rawArm is a program written against the client library the way the
// incumbent's Bigtable backend was: a read of the latest cell of cfn:cn, and a
// write of one cell at the client's timestamp.
type rawArm struct {
	client *bt.Client
	conn   *grpc.ClientConn
	table  *bt.Table
	seam   *seam
}

func (a *rawArm) Conn() harness.RemoteConn {
	return &rawConn{handle: handle{tally: &rpcTally{}}, table: a.table}
}

func (a *rawArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: a.seam.conns.Load()}
}

func (a *rawArm) Close() error {
	err := a.client.Close()
	_ = a.conn.Close()
	return err
}

type rawConn struct {
	handle
	table *bt.Table
}

// latest is the incumbent's read filter (storage_bigtable.go:153-:154).
var latest = bt.RowFilter(bt.ChainFilters(bt.ColumnFilter(qualifier), bt.LatestNFilter(1)))

func valueOf(row bt.Row) ([]byte, bool) {
	for _, item := range row[family] {
		if item.Column == family+":"+qualifier {
			return item.Value, true
		}
	}
	return nil, false
}

func (c *rawConn) Get(ctx context.Context, key string) (int, bool, error) {
	before := c.begin()
	row, err := c.table.ReadRow(c.attach(ctx), key, latest)
	if err != nil {
		return 0, false, err
	}
	v, ok := valueOf(row)
	c.charge(before, len(key), len(v))
	return len(v), ok, nil
}

func (c *rawConn) Set(ctx context.Context, key string, value []byte) error {
	before := c.begin()
	m := bt.NewMutation()
	m.Set(family, qualifier, bt.Now(), value)
	if err := c.table.Apply(c.attach(ctx), key, m); err != nil {
		return err
	}
	c.charge(before, len(key), len(value))
	return nil
}

func (c *rawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	before := c.begin()
	var found, bytes, keyBytes int
	for _, k := range keys {
		keyBytes += len(k)
	}
	err := c.table.ReadRows(c.attach(ctx), bt.RowList(keys), func(row bt.Row) bool {
		if v, ok := valueOf(row); ok {
			found++
			bytes += len(v)
		}
		return true
	}, latest)
	if err != nil {
		return 0, 0, err
	}
	c.charge(before, keyBytes, bytes)
	return found, bytes, nil
}

// Pipeline is the batch: a row list is already one request, and the cells
// that would pipeline are not registered.
func (c *rawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// adapterArm is the driver over a client connection built the same way.
type adapterArm struct {
	store *bigtable.Store
	conn  *grpc.ClientConn
	seam  *seam
}

func (a *adapterArm) Conn() harness.RemoteConn {
	return &adapterConn{handle: handle{tally: &rpcTally{}}, store: a.store}
}

func (a *adapterArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: a.seam.conns.Load()}
}

func (a *adapterArm) Close() error {
	err := a.store.Close()
	_ = a.conn.Close()
	return err
}

type adapterConn struct {
	handle
	store   *bigtable.Store
	results []iqkvs.GetResult
}

func (c *adapterConn) Get(ctx context.Context, key string) (int, bool, error) {
	before := c.begin()
	v, found, err := c.store.Get(c.attach(ctx), key)
	if err != nil {
		return 0, false, err
	}
	c.charge(before, len(key), len(v))
	return len(v), found, nil
}

func (c *adapterConn) Set(ctx context.Context, key string, value []byte) error {
	before := c.begin()
	if err := c.store.Set(c.attach(ctx), key, value); err != nil {
		return err
	}
	c.charge(before, len(key), len(value))
	return nil
}

func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	before := c.begin()
	var err error
	c.results, err = c.store.GetMany(c.attach(ctx), keys, c.results[:0])
	if err != nil {
		return 0, 0, err
	}
	var found, bytes, keyBytes int
	for _, r := range c.results {
		keyBytes += len(r.Key)
		if r.Err != nil {
			return 0, 0, r.Err
		}
		if r.Found {
			found++
			bytes += len(r.Value)
		}
	}
	c.charge(before, keyBytes, bytes)
	return found, bytes, nil
}

func (c *adapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// fixture starts a bttest server for one cell, with a table for each arm, and
// returns the cell's two arms. The server is closed when the benchmark ends.
func fixture(tb testing.TB) harness.RemoteFixture {
	srv, err := bttest.NewServer("localhost:0")
	if err != nil {
		tb.Fatalf("starting bttest: %v", err)
	}
	tb.Cleanup(srv.Close)
	ctx := context.Background()
	conn, err := grpc.NewClient("passthrough:///"+srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		tb.Fatal(err)
	}
	admin, err := bt.NewAdminClient(ctx, project, instance, option.WithGRPCConn(conn))
	if err != nil {
		tb.Fatal(err)
	}
	for _, table := range []string{"raw", "adapter"} {
		if err := admin.CreateTable(ctx, table); err != nil {
			tb.Fatal(err)
		}
		if err := admin.CreateColumnFamily(ctx, table, family); err != nil {
			tb.Fatal(err)
		}
	}
	_ = admin.Close()
	_ = conn.Close()

	return harness.RemoteFixture{
		Raw: func(ctx context.Context) (harness.RemoteClient, error) {
			s := &seam{}
			client, c, err := dial(ctx, srv.Addr, s)
			if err != nil {
				return nil, err
			}
			return &rawArm{client: client, conn: c, table: client.Open("raw"), seam: s}, nil
		},
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			s := &seam{}
			conn, err := grpc.NewClient("passthrough:///"+srv.Addr,
				grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(s))
			if err != nil {
				return nil, err
			}
			store, err := bigtable.Open(ctx, bigtable.Config{
				Project: project, Instance: instance, Table: "adapter",
				ClientOptions: []option.ClientOption{option.WithGRPCConn(conn)},
			})
			if err != nil {
				_ = conn.Close()
				return nil, err
			}
			return &adapterArm{store: store, conn: conn, seam: s}, nil
		},
		Seam: harness.RemoteSeam{RoundTripsObserved: true},
	}
}
