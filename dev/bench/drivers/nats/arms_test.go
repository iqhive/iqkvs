package natsbench

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/nats"
)

// armFraming is the byte model's framing per message, as the other model
// cells charge it.
const armFraming = 16

// handle is a per-goroutine handle's accounting, charged per operation.
type handle struct{ counts harness.RemoteCounts }

func (h *handle) charge(keyBytes, valueBytes int) {
	h.counts.Requests++
	h.counts.RoundTrips++
	h.counts.WireBytes += 2*armFraming + uint64(keyBytes) + uint64(valueBytes)
}

func (h *handle) Counts() harness.RemoteCounts { return h.counts }

type rawArm struct {
	conn *natsgo.Conn
	kv   jetstream.KeyValue
}

func (a *rawArm) Conn() harness.RemoteConn { return &rawConn{kv: a.kv} }
func (a *rawArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: 1}
}
func (a *rawArm) Close() error { a.conn.Close(); return nil }

type rawConn struct {
	handle
	kv jetstream.KeyValue
}

func (c *rawConn) Get(ctx context.Context, key string) (int, bool, error) {
	e, err := c.kv.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		c.charge(len(key), 0)
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	c.charge(len(key), len(e.Value()))
	return len(e.Value()), true, nil
}

func (c *rawConn) Set(ctx context.Context, key string, value []byte) error {
	if _, err := c.kv.Put(ctx, key, value); err != nil {
		return err
	}
	c.charge(len(key), len(value))
	return nil
}

func (c *rawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	var found, bytes int
	for _, k := range keys {
		n, ok, err := c.Get(ctx, k)
		if err != nil {
			return 0, 0, err
		}
		if ok {
			found++
			bytes += n
		}
	}
	return found, bytes, nil
}

func (c *rawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

type adapterArm struct {
	conn  *natsgo.Conn
	store *nats.Store
}

func (a *adapterArm) Conn() harness.RemoteConn { return &adapterConn{store: a.store} }
func (a *adapterArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: 1}
}

func (a *adapterArm) Close() error {
	err := a.store.Close()
	a.conn.Close()
	return err
}

type adapterConn struct {
	handle
	store *nats.Store
}

func (c *adapterConn) Get(ctx context.Context, key string) (int, bool, error) {
	v, found, err := c.store.Get(ctx, key)
	if err != nil {
		return 0, false, err
	}
	c.charge(len(key), len(v))
	return len(v), found, nil
}

func (c *adapterConn) Set(ctx context.Context, key string, value []byte) error {
	if err := c.store.Set(ctx, key, value); err != nil {
		return err
	}
	c.charge(len(key), len(value))
	return nil
}

// GetMany is a Get per key on this arm too: the driver offers no batch, so
// the program a caller writes is the loop.
func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	var found, bytes int
	for _, k := range keys {
		n, ok, err := c.Get(ctx, k)
		if err != nil {
			return 0, 0, err
		}
		if ok {
			found++
			bytes += n
		}
	}
	return found, bytes, nil
}

func (c *adapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// fixture starts a server for one cell, with a bucket for each arm.
func fixture(tb testing.TB) harness.RemoteFixture {
	dir := tb.TempDir()
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: dir, NoLog: true, NoSigs: true})
	if err != nil {
		tb.Fatal(err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		tb.Fatal("nats-server did not become ready")
	}
	tb.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
		_ = os.RemoveAll(dir)
	})
	ctx := context.Background()
	admin, err := natsgo.Connect(srv.ClientURL())
	if err != nil {
		tb.Fatal(err)
	}
	js, err := jetstream.New(admin)
	if err != nil {
		tb.Fatal(err)
	}
	for _, b := range []string{"raw", "adapter"} {
		if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: b, History: 1, Storage: jetstream.MemoryStorage}); err != nil {
			tb.Fatal(err)
		}
	}
	admin.Close()

	return harness.RemoteFixture{
		Raw: func(ctx context.Context) (harness.RemoteClient, error) {
			conn, err := natsgo.Connect(srv.ClientURL())
			if err != nil {
				return nil, err
			}
			js, err := jetstream.New(conn)
			if err != nil {
				conn.Close()
				return nil, err
			}
			kv, err := js.KeyValue(ctx, "raw")
			if err != nil {
				conn.Close()
				return nil, err
			}
			return &rawArm{conn: conn, kv: kv}, nil
		},
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			conn, err := natsgo.Connect(srv.ClientURL())
			if err != nil {
				return nil, err
			}
			store, err := nats.Open(ctx, nats.Config{Conn: conn, Bucket: "adapter"})
			if err != nil {
				conn.Close()
				return nil, fmt.Errorf("opening the adapter arm: %w", err)
			}
			return &adapterArm{conn: conn, store: store}, nil
		},
		Seam: harness.RemoteSeam{},
	}
}
