package memory

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/cow"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/striped"
)

// ReadMostly is the engine for workloads that read far more than they write.
//
// Its read path takes no lock and writes nothing to shared memory, so readers
// do not interfere with one another however many cores are reading. Its writes
// replace a shard, which is affordable at a hundred thousand reads per write
// and ruinous at ten. [Balanced] is the engine for the other end.
//
// It implements the portable [iqkvs.Store] and every optional interface it can
// honour. It also offers context-free fast paths on the concrete type, for hot
// loops that have no context to pass.
type ReadMostly struct {
	*store
}

// NewReadMostly returns a store for read-dominated workloads.
//
// It panics if the configuration cannot work, because that is a programming
// error and finding it at the first failing operation would be worse. Use
// [Config.Validate] if you would rather have the error.
func NewReadMostly(cfg Config) *ReadMostly {
	if err := cfg.Validate(EngineCOW); err != nil {
		panic(err.Error())
	}
	prepared := cfg.defaults()

	table := cow.New(cow.Config{
		Shards:          prepared.Shards,
		Hasher:          prepared.Hasher,
		ExpectedEntries: prepared.ExpectedEntries,
	})
	return &ReadMostly{store: newStore(table, cfg)}
}

// Snapshot returns a point-in-time view of the store.
//
// The view is unaffected by later writes. It holds the generations it was taken
// from alive, so a long-lived snapshot of a store that is being written to
// keeps every superseded generation in memory: release it when done.
func (r *ReadMostly) Snapshot() *Snapshot {
	sn, ok := r.table.(engine.Snapshotter)
	if !ok {
		return nil
	}
	return &Snapshot{view: sn.Snapshot(), store: r.store}
}

// Descriptor describes this store.
func (r *ReadMostly) Descriptor() iqkvs.Descriptor {
	return r.descriptor("read-mostly")
}

// Balanced is the engine for workloads that read and write in similar
// proportions.
//
// Its writes cost the same whatever the store holds, because nothing is copied.
// Its reads take a read lock, which is itself a write to a shared cache line,
// so readers do interfere with one another as the core count rises. [ReadMostly]
// is the engine for the other end.
type Balanced struct {
	*store
}

// NewBalanced returns a store for balanced workloads.
//
// It panics if the configuration cannot work. Use [Config.Validate] if you
// would rather have the error.
func NewBalanced(cfg Config) *Balanced {
	if err := cfg.Validate(EngineStriped); err != nil {
		panic(err.Error())
	}
	prepared := cfg.defaults()

	table := striped.New(striped.Config{
		Shards:          prepared.Shards,
		Hasher:          prepared.Hasher,
		ExpectedEntries: prepared.ExpectedEntries,
	})
	return &Balanced{store: newStore(table, cfg)}
}

// Descriptor describes this store.
func (b *Balanced) Descriptor() iqkvs.Descriptor {
	return b.descriptor("balanced")
}

// Snapshot is a point-in-time view of a [ReadMostly] store.
type Snapshot struct {
	view  engine.Snapshot
	store *store
}

// Get returns the value stored under key as of the snapshot.
func (s *Snapshot) Get(key string) ([]byte, bool) {
	if s == nil || s.view == nil {
		return nil, false
	}
	r, ok := s.view.Get(s.store.table.Hash(key), key, s.store.nowIfNeeded())
	if !ok {
		return nil, false
	}
	return []byte(r.Val), true
}

// LoadString returns the value as a string, without copying it.
//
// Retention hazard: a zero-copy result keeps the backing memory alive. With
// arena or struct-of-arrays layouts a 20-byte value may pin a multi-megabyte
// arena or a whole superseded table for as long as the result is referenced.
// Copy (Get/Append) before long-term storage.
func (s *Snapshot) LoadString(key string) (string, bool) {
	if s == nil || s.view == nil {
		return "", false
	}
	r, ok := s.view.Get(s.store.table.Hash(key), key, s.store.nowIfNeeded())
	return r.Val, ok
}

// Len returns the number of entries in the snapshot.
func (s *Snapshot) Len() int64 {
	if s == nil || s.view == nil {
		return 0
	}
	return s.view.Len()
}

// Range visits every entry in the snapshot.
func (s *Snapshot) Range(fn func(key, value string) bool) {
	if s == nil || s.view == nil {
		return
	}
	s.view.Range(s.store.nowIfNeeded(), func(k string, r engine.Record) bool {
		return fn(k, r.Val)
	})
}

// Release drops the view, so that the generations it holds can be collected.
//
// Forgetting to call it is how a snapshot becomes a memory leak: it keeps every
// generation it was taken from alive for as long as it exists.
func (s *Snapshot) Release() {
	if s != nil && s.view != nil {
		s.view.Release()
		s.view = nil
	}
}
