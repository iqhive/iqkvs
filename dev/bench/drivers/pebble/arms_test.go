package pebblebench

import (
	"context"
	"errors"
	"path/filepath"

	pdb "github.com/cockroachdb/pebble/v2"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/pebble"
)

// silent is a Pebble logger that writes nothing, given to both arms.
type silent struct{}

func (silent) Infof(string, ...any)         {}
func (silent) Errorf(string, ...any)        {}
func (silent) Fatalf(f string, args ...any) { panic(errors.New("pebble: fatal: " + f)) }

// rawArm is a program written against Pebble directly: the comparison's other
// side, and what a caller who did not use this library would have.
type rawArm struct{ db *pdb.DB }

func openRaw(dir string) (harness.RemoteClient, error) {
	db, err := pdb.Open(filepath.Join(dir, "raw"), &pdb.Options{Logger: silent{}})
	if err != nil {
		return nil, err
	}
	return &rawArm{db: db}, nil
}

func (a *rawArm) Conn() harness.RemoteConn           { return &rawConn{db: a.db} }
func (a *rawArm) Transport() harness.RemoteTransport { return harness.RemoteTransport{} }
func (a *rawArm) Close() error                       { return a.db.Close() }

// rawConn is one goroutine's handle on the raw arm. It counts nothing, because
// there is nothing at a function call for it to count, and the seam says so.
type rawConn struct{ db *pdb.DB }

func (c *rawConn) Get(_ context.Context, key string) (int, bool, error) {
	v, closer, err := c.db.Get([]byte(key))
	if errors.Is(err, pdb.ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	n := len(v)
	return n, true, closer.Close()
}

func (c *rawConn) Set(_ context.Context, key string, value []byte) error {
	return c.db.Set([]byte(key), value, pdb.NoSync)
}

func (c *rawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	var found, bytes int
	for _, key := range keys {
		n, ok, err := c.Get(ctx, key)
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

// Pipeline is the batch. A library call is not a request, so there is nothing
// for a client to pipeline, and the cells that would show the difference are
// not registered; this exists because the interface has it.
func (c *rawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

func (c *rawConn) Counts() harness.RemoteCounts { return harness.RemoteCounts{} }

// adapterArm is the same backend through this library's store surface.
type adapterArm struct{ store *pebble.Store }

func openAdapter(ctx context.Context, dir string) (harness.RemoteClient, error) {
	s, err := pebble.Open(ctx, pebble.Config{Dir: filepath.Join(dir, "adapter"), NoSync: true})
	if err != nil {
		return nil, err
	}
	return &adapterArm{store: s}, nil
}

func (a *adapterArm) Conn() harness.RemoteConn { return &adapterConn{store: a.store} }
func (a *adapterArm) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{}
}
func (a *adapterArm) Close() error { return a.store.Close() }

type adapterConn struct {
	store   *pebble.Store
	results []iqkvs.GetResult
}

func (c *adapterConn) Get(ctx context.Context, key string) (int, bool, error) {
	value, found, err := c.store.Get(ctx, key)
	return len(value), found, err
}

func (c *adapterConn) Set(ctx context.Context, key string, value []byte) error {
	return c.store.Set(ctx, key, value)
}

func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	var err error
	c.results, err = c.store.GetMany(ctx, keys, c.results[:0])
	if err != nil {
		return 0, 0, err
	}
	var found, bytes int
	for _, r := range c.results {
		if r.Err != nil {
			return 0, 0, r.Err
		}
		if r.Found {
			found++
			bytes += len(r.Value)
		}
	}
	return found, bytes, nil
}

func (c *adapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

func (c *adapterConn) Counts() harness.RemoteCounts { return harness.RemoteCounts{} }

// fixture returns the two arms of one cell, each over a directory of its own
// in dir.
func fixture(dir string) harness.RemoteFixture {
	return harness.RemoteFixture{
		Raw: func(context.Context) (harness.RemoteClient, error) { return openRaw(dir) },
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			return openAdapter(ctx, dir)
		},
		// The backend is in this process. See the package documentation.
		Seam: harness.RemoteSeam{NoWire: true},
	}
}
