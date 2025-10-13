package bboltbench

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	bolt "go.etcd.io/bbolt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/bbolt"
)

// bucket is the bucket both arms keep their keys in.
var bucket = []byte("bench")

// rawArm is a program written against bbolt directly: the comparison's other
// side, and what a caller who did not use this library would have.
type rawArm struct{ db *bolt.DB }

func openRaw(dir string) (harness.RemoteClient, error) {
	db, err := bolt.Open(filepath.Join(dir, "raw.db"), 0o600, &bolt.Options{NoSync: true})
	if err != nil {
		return nil, err
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, cerr := tx.CreateBucketIfNotExists(bucket)
		return cerr
	}); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &rawArm{db: db}, nil
}

func (a *rawArm) Conn() harness.RemoteConn           { return &rawConn{db: a.db} }
func (a *rawArm) Transport() harness.RemoteTransport { return harness.RemoteTransport{} }
func (a *rawArm) Close() error                       { return a.db.Close() }

// rawConn is one goroutine's handle on the raw arm. It counts nothing, because
// there is nothing at a function call for it to count, and the seam says so.
type rawConn struct{ db *bolt.DB }

func (c *rawConn) Get(_ context.Context, key string) (int, bool, error) {
	var n int
	var found bool
	err := c.db.View(func(tx *bolt.Tx) error {
		v := tx.Bucket(bucket).Get([]byte(key))
		n, found = len(v), v != nil
		return nil
	})
	return n, found, err
}

func (c *rawConn) Set(_ context.Context, key string, value []byte) error {
	return c.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucket).Put([]byte(key), value)
	})
}

func (c *rawConn) GetMany(_ context.Context, keys []string) (int, int, error) {
	var found, bytes int
	err := c.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		for _, key := range keys {
			if v := b.Get([]byte(key)); v != nil {
				found++
				bytes += len(v)
			}
		}
		return nil
	})
	return found, bytes, err
}

// Pipeline is the batch. A library call is not a request, so there is nothing
// for a client to pipeline, and the cells that would show the difference are
// not registered; this exists because the interface has it.
func (c *rawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

func (c *rawConn) Counts() harness.RemoteCounts { return harness.RemoteCounts{} }

// adapterArm is the same backend through this library's store surface.
type adapterArm struct{ store *bbolt.Store }

func openAdapter(ctx context.Context, dir string) (harness.RemoteClient, error) {
	s, err := bbolt.Open(ctx, bbolt.Config{
		Path:         filepath.Join(dir, "adapter.db"),
		Bucket:       string(bucket),
		CreateBucket: true,
		NoSync:       true,
	})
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
	store   *bbolt.Store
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

// fixture returns the two arms of one cell, each over a file of its own in dir.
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

// errNotABucket is what an arm returns when the file it opened has lost the
// bucket both arms write into, which would make every figure below meaningless.
var errNotABucket = errors.New("the bench bucket is missing")

// assertBucket is used by the tests beside these cells.
func assertBucket(db *bolt.DB) error {
	return db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(bucket) == nil {
			return fmt.Errorf("%w in %s", errNotABucket, db.Path())
		}
		return nil
	})
}
