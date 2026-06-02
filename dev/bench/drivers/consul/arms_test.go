package consulbench

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/integration"
	"github.com/iqhive/iqkvs/driver/consul"
)

const armFraming = 16

type handle struct{ counts harness.RemoteCounts }

func (h *handle) charge(keyBytes, valueBytes int) {
	h.counts.Requests++
	h.counts.RoundTrips++
	h.counts.WireBytes += 2*armFraming + uint64(keyBytes) + uint64(valueBytes)
}

func (h *handle) Counts() harness.RemoteCounts { return h.counts }

var prefixes atomic.Int64

type rawArm struct {
	kv     *api.KV
	prefix string
}

func (a *rawArm) Conn() harness.RemoteConn { return &rawConn{kv: a.kv, prefix: a.prefix} }
func (a *rawArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: 1}
}
func (a *rawArm) Close() error { return nil }

type rawConn struct {
	handle
	kv     *api.KV
	prefix string
}

var consistent = &api.QueryOptions{RequireConsistent: true}

func (c *rawConn) Get(ctx context.Context, k string) (int, bool, error) {
	p, _, err := c.kv.Get(c.prefix+k, consistent.WithContext(ctx))
	if err != nil {
		return 0, false, err
	}
	if p == nil {
		c.charge(len(k), 0)
		return 0, false, nil
	}
	c.charge(len(k), len(p.Value))
	return len(p.Value), true, nil
}

func (c *rawConn) Set(ctx context.Context, k string, value []byte) error {
	if _, err := c.kv.Put(&api.KVPair{Key: c.prefix + k, Value: value}, (&api.WriteOptions{}).WithContext(ctx)); err != nil {
		return err
	}
	c.charge(len(k), len(value))
	return nil
}

// GetMany is a Get per key: the client library has no batch read, and a
// transaction of reads is the thing the adapter adds.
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

type adapterArm struct{ store *consul.Store }

func (a *adapterArm) Conn() harness.RemoteConn { return &adapterConn{store: a.store} }
func (a *adapterArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: 1}
}
func (a *adapterArm) Close() error { return a.store.Close() }

type adapterConn struct {
	handle
	store   *consul.Store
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

// GetMany is one transaction of reads, which is one request. It is charged as
// one wait although the raw arm's is several, which is the difference the
// batch row is about; the seam does not compare round trips.
func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	var err error
	c.results, err = c.store.GetMany(ctx, keys, c.results[:0])
	if err != nil {
		return 0, 0, err
	}
	var found, bytes, kb int
	for _, r := range c.results {
		if r.Err != nil {
			return 0, 0, r.Err
		}
		kb += len(r.Key)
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

// fixture gives each arm a prefix of its own on the stack's agent, cleared
// when the benchmark ends.
func fixture(tb testing.TB) harness.RemoteFixture {
	addr := integration.Address(tb, integration.Consul)
	n := prefixes.Add(1)
	rawPrefix := fmt.Sprintf("bench/%d/%d/raw/", os.Getpid(), n)
	adapterPrefix := fmt.Sprintf("bench/%d/%d/adapter", os.Getpid(), n)
	c, err := api.NewClient(&api.Config{Address: addr})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		_, _ = c.KV().DeleteTree(rawPrefix, nil)
		_, _ = c.KV().DeleteTree(adapterPrefix+"/", nil)
	})
	return harness.RemoteFixture{
		Raw: func(context.Context) (harness.RemoteClient, error) {
			return &rawArm{kv: c.KV(), prefix: rawPrefix}, nil
		},
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			s, err := consul.Open(ctx, consul.Config{Address: addr, Prefix: adapterPrefix, Consistent: true})
			if err != nil {
				return nil, err
			}
			return &adapterArm{store: s}, nil
		},
		Seam: harness.RemoteSeam{ConnectionsMayDiffer: true},
	}
}
