package memory

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/clht"
	"github.com/iqhive/iqkvs/memory/internal/cow"
	"github.com/iqhive/iqkvs/memory/internal/cowrcu"
	"github.com/iqhive/iqkvs/memory/internal/cowsingle"
	"github.com/iqhive/iqkvs/memory/internal/delta"
	"github.com/iqhive/iqkvs/memory/internal/dir"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/freeze"
	"github.com/iqhive/iqkvs/memory/internal/hamt"
	"github.com/iqhive/iqkvs/memory/internal/mutexmap"
	"github.com/iqhive/iqkvs/memory/internal/rmk"
	"github.com/iqhive/iqkvs/memory/internal/seqlock"
	"github.com/iqhive/iqkvs/memory/internal/striped"
	"github.com/iqhive/iqkvs/memory/internal/swisslock"
	"github.com/iqhive/iqkvs/memory/internal/syncmaptable"
)

// newTable builds the table structure a resolved kind names.
//
// It is a switch rather than a map from kind to constructor, because a
// package-level map is mutable global state whatever the intention and a switch
// is what the compiler can see through anyway. That is the restriction on mutable package state, and it is
// why adding a candidate means adding a case here rather than registering one
// from an init function nobody can find.
//
// The kind must already have been resolved and validated by
// [Config.engineKind] and [Config.Validate]; a kind that reaches here without a
// case is a candidate somebody forgot to finish wiring, and it stops the
// process rather than silently becoming the default.
//
// The two directory kinds are the only ones handed [Config.MaxShardEntries],
// because they are the only ones with a directory to size, and
// [Config.Validate] refuses that field for every other kind rather than letting
// it arrive here and be dropped. [Config.OrderedScan] reaches exactly one kind,
// [EngineRMK], for the same reason and under the same refusal, and so does
// [Config.EvictionSeed], which reaches the one kind that builds a policy and a
// filter for it to seed.
//
// onEvict is the front end's eviction callback and belongs to the one kind that
// evicts, which is why it is a parameter rather than a field of the prepared
// configuration: a table that never discards an entry has nothing to call it
// with, and passing nil for the one that does is a store that would evict in
// silence. That is what the guard in the evicting case refuses.
func newTable(kind EngineKind, prepared Config, onEvict func(key string, r engine.Record)) engine.Engine {
	switch kind {
	case EngineCOW:
		return cow.New(cow.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineStriped:
		return striped.New(striped.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineCOWSingle:
		return cowsingle.New(cowsingle.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineDirSwiss:
		return dir.NewSwiss(dir.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
			// [Config.MaxShardEntries] under the name the directory gives it.
			// Zero is passed through rather than defaulted here, so that what a
			// zero means stays the directory's own answer and is not repeated
			// in a second place that could drift from it.
			SegmentSize: prepared.MaxShardEntries,
		})
	case EngineDirMap:
		return dir.New(dir.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
			SegmentSize:     prepared.MaxShardEntries,
		})
	case EngineHAMT:
		return hamt.New(hamt.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineFreeze:
		return freeze.New(freeze.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineDelta:
		return delta.New(delta.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineCOWRCU:
		return cowrcu.New(cowrcu.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineRMK:
		return rmk.New(rmk.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
			// [Config.OrderedScan] under the name the table gives it. This is
			// the only kind handed it, because it is the only one that keeps
			// its keys in bytewise order, and [Config.Validate] refuses the
			// field for every other kind rather than letting it arrive here
			// and be dropped.
			Ordered: prepared.OrderedScan,
		})
	case EngineSyncMap:
		return syncmaptable.New(syncmaptable.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineMutexMap:
		return mutexmap.New(mutexmap.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineSwissLock:
		return swisslock.New(swisslock.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineCLHT:
		return clht.New(clht.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineSeqLock:
		return seqlock.New(seqlock.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
		})
	case EngineBounded:
		if onEvict == nil {
			// Reached only by a constructor that resolved to this table without
			// going through [newCache]. Such a store evicts with nothing
			// listening: no eviction events, an entry count that only rises,
			// and an expired entry the policy discarded counted as a loss. All
			// three are silent, so this is not, and it names the way in that
			// wires them.
			panic("memory: the bounded table was built without an eviction callback; " +
				"an evicting configuration must be built through newCache")
		}
		return bounded.New(bounded.Config{
			Shards:          prepared.Shards,
			Hasher:          prepared.Hasher,
			ExpectedEntries: prepared.ExpectedEntries,
			MaxEntries:      prepared.MaxEntries,
			Policy:          prepared.Eviction,
			Admission:       prepared.Admission,
			// [Config.EvictionSeed] under the name the table gives it. The
			// table hands one seed to every shard's policy and to every
			// shard's filter, so this one field is what makes a bounded
			// store's choices repeatable, and a store built without it here
			// was built with a seed of zero whatever the caller wrote: the
			// table then let each policy and each sketch draw its own, and no
			// hit ratio from such a store could be got a second time.
			PolicySeed: prepared.EvictionSeed,
			OnEvict:    onEvict,
		})
	case EngineDefault:
		// Unreachable: [Config.engineKind] resolves the default to the role's
		// own engine before anything gets here.
		panic("memory: the default engine was not resolved before construction")
	default:
		panic("memory: no table is wired for " + kind.String())
	}
}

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

	// writer is the managed queue [Config.Writer] asked for, reached through
	// [ReadMostly.Writer]. It is never nil, because a configuration that asked
	// for no queue produces a pass-through rather than an absence.
	writer *Writer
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
	// No cache here, and the nil callback below says so: an evicting table has
	// no snapshot, and [Config.Validate] refuses it for this role rather than
	// letting this constructor hand back a store whose Snapshot returns nothing.
	prepared := cfg.defaults()
	table := newTable(cfg.engineKind(EngineCOW), prepared, nil)
	s := newStore(table, cfg)
	return &ReadMostly{store: s, writer: NewWriter(s, cfg)}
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

// Writer returns the managed asynchronous writer [Config.Writer] configured.
//
// This is what that field is for. The store builds the writer, owns its
// goroutine and drains it on [ReadMostly.Close], which is the part a caller
// assembling their own queue in front of a store is most likely to get wrong,
// and a caller who wants one therefore asks for it in the configuration rather
// than by calling [NewWriter] themselves.
//
// The writer is a separate way in rather than a mode of the store: the store's
// own Set is still synchronous and is never delayed by the queue, so a caller
// can put the writes that may lag behind through here and keep the ones whose
// answer matters going straight to the store. What that costs, and it is not
// small, is in [Writer]: a write through the queue has not happened when it
// returns and is invisible to every read until the drain goroutine reaches it.
// [ReadMostly.Flush] is where the store answers for that, so a caller who was
// handed the store rather than the writer has a way to wait for it.
//
// It is never nil. A configuration with a queue depth of zero, which is the
// default, gets a pass-through that applies every write on the calling
// goroutine and starts nothing in the background, so that code holding a store
// need not ask which sort of writer it was given.
//
// The queue merges writes to one key that are waiting together when
// [WriterConfig.Coalescing] asked it to, on this engine and on every other,
// because the merge happens in the queue rather than in the table behind it.
// What that changes for a reader and for a subscriber is in [Writer], and it is
// a change of meaning rather than of timing, which is why it is off by default.
func (r *ReadMostly) Writer() *Writer { return r.writer }

// Features returns the optional interfaces this store offers.
func (r *ReadMostly) Features() iqkvs.FeatureSet { return r.featureSet(r) }

// Flush applies everything this store's own queue has accepted, and then
// returns.
//
// It is [store.Flush] for a store that owns a writer, and the difference is the
// whole point of the method here. A write the queue acknowledged is neither
// applied nor visible until the drain goroutine reaches it, so the store's own
// flush, which is a no-op because an in-memory write is already as durable as
// it will get, would report that a write had landed at the moment it had not.
// [iqkvs.Flusher] says a flush blocks until writes issued before the call have
// become visible where durability does not apply, and a caller holding the
// portable [iqkvs.Store] cannot reach [ReadMostly.Writer] to drain it
// themselves: they read [iqkvs.CapFlush] in the descriptor and call this. So
// this is where that capability is made true rather than in a note telling them
// to flush something else as well.
//
// It reports the first error the queue produced and has not already handed
// back, for the reason [Writer.Flush] does: a write that failed after it was
// acknowledged has no other way to the caller who made it. A store whose
// configuration asked for no queue has nothing to wait for and returns as the
// store's own flush does, and so does a store whose queue the caller closed
// themselves, which [Writer.Close] invites by leaving the store open: a drained
// queue has nothing outstanding, and this method answers for the store rather
// than for the queue's own state. A closed store is the case that is still
// refused, which is why the store is asked first; see [flushStoreThenWriter].
func (r *ReadMostly) Flush(ctx context.Context) error {
	return flushStoreThenWriter(ctx, r.writer, r.store)
}

// Close drains the store's writer and then releases the store.
//
// In that order, because the queue is drained into the store it writes to and
// a store closed first would refuse every write the writer had already
// acknowledged. It is idempotent, and it returns the first error the queue
// produced and has not already reported.
//
// A store that is never closed has its goroutines, the writer's included,
// stopped when the collector frees it, once nothing refers to the store or to
// its writer and the queue has been applied. That is a backstop for a forgotten
// Close and not a substitute for one; the package documentation's section on
// lifetime says what it does not cover.
func (r *ReadMostly) Close() error { return closeWriterThenStore(r.writer, r.store) }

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

	// writer is the managed queue [Config.Writer] asked for, reached through
	// [Balanced.Writer]. It is never nil, for the reason [ReadMostly.Writer]
	// gives.
	writer *Writer

	// evicting is the bounded machinery this store was built on, when the
	// configuration asked for eviction, and nil otherwise. It is what makes a
	// store built that way keep, discard, count and describe entries exactly as
	// one built by [NewBalancedCache] does; see [NewBalanced].
	//
	// The queue is the one thing it cannot make identical, and the reason it
	// does not have to: [Config.Validate] refuses a queue depth alongside an
	// eviction policy, because the cache constructors build no writer and
	// cannot tell a caller so. The writer above is therefore a pass-through
	// whenever this field is set, and the two stores differ in the method one
	// of them offers rather than in what either of them does with a write.
	evicting *cache
}

// NewBalanced returns a store for balanced workloads.
//
// Naming a policy in [Config.Eviction] alongside [Config.MaxEntries] selects the
// evicting table here as it does anywhere else, which is what both fields'
// documentation describes, and the store it returns is then a cache in every
// respect: it publishes its evictions, keeps the accounting bounded mode keeps,
// and reports the bound and [iqkvs.MayEvict] in its descriptor. It reaches that
// through [newCache], the same way [NewBalancedCache] does, because a
// documented configuration that quietly did something else would be worse than
// either behaviour. What that store gives up against an unbounded one is in
// [cache], and a caller who cannot accept losing a key checks the descriptor
// rather than the constructor's name.
//
// It gives up the queue as well, and that is the one place the two roads part.
// A configuration that names an eviction policy and a queue depth is refused by
// [Config.Validate] and so panics here, because the two cache constructors
// build the same table from the same field and have no writer to put a queue
// in: a depth honoured on this road and dropped in silence on theirs is exactly
// what the refusal exists to prevent. [Balanced.Writer] on such a store
// is therefore the pass-through a configuration with no queue depth always
// gets, and a caller who wants a queue in front of a cache builds one with
// [NewWriter] and closes it before the store.
//
// It panics if the configuration cannot work. Use [Config.Validate] if you
// would rather have the error.
func NewBalanced(cfg Config) *Balanced {
	if err := cfg.Validate(EngineStriped); err != nil {
		panic(err.Error())
	}
	if cfg.engineKind(EngineStriped).evicts() {
		c := newCache(cfg)
		return &Balanced{store: c.store, writer: NewWriter(c.store, cfg), evicting: c}
	}
	prepared := cfg.defaults()
	table := newTable(cfg.engineKind(EngineStriped), prepared, nil)
	s := newStore(table, cfg)
	return &Balanced{store: s, writer: NewWriter(s, cfg)}
}

// Writer returns the managed asynchronous writer [Config.Writer] configured.
//
// It is the same arrangement [ReadMostly.Writer] describes, including that it
// is never nil and that the store's own writes stay synchronous.
func (b *Balanced) Writer() *Writer { return b.writer }

// Features returns the optional interfaces this store offers.
func (b *Balanced) Features() iqkvs.FeatureSet { return b.featureSet(b) }

// Flush applies everything this store's own queue has accepted, and then
// returns.
//
// It is [ReadMostly.Flush] for the other engine, and for the same reason.
func (b *Balanced) Flush(ctx context.Context) error {
	return flushStoreThenWriter(ctx, b.writer, b.store)
}

// Close drains the store's writer and then releases the store.
//
// It is [ReadMostly.Close] for the other engine, and for the same reason.
func (b *Balanced) Close() error { return closeWriterThenStore(b.writer, b.store) }

// flushStoreThenWriter answers a flush for a front end that owns a queue.
//
// The store is asked first, so that a nil or cancelled context and a closed
// store are refused before anything waits, and so that the caller gets the
// store's own error for those rather than the writer's. Nothing about the store
// itself needs flushing, which is what makes the queue the whole of the work
// here.
//
// This order is also what keeps the two closures apart. The caller may close
// the writer without closing the store, so the writer's state cannot be allowed
// to decide the answer: a store that is open and still accepting writes reports
// what its queue has outstanding, which for a drained queue is nothing, and only
// a closed store reports closed. Both halves are needed, and both were once
// wrong at the same time.
func flushStoreThenWriter(ctx context.Context, w *Writer, s *store) error {
	if err := s.Flush(ctx); err != nil {
		return err
	}
	return w.Flush(ctx)
}

// closeWriterThenStore shuts a front end down in the one order that keeps the
// writer's promise.
//
// The queue is drained into a store that is still open, and only then is the
// store released. Closing the store first would turn every write the queue had
// already acknowledged into an ErrClosed nobody asked for. The store's own
// close runs whatever the drain reported, because a failed write is not a
// reason to leak a sweeper goroutine.
func closeWriterThenStore(w *Writer, s *store) error {
	err := w.Close()
	if closeErr := s.Close(); err == nil {
		err = closeErr
	}
	return err
}

// Descriptor describes this store, including that it may evict when the
// configuration asked for eviction.
func (b *Balanced) Descriptor() iqkvs.Descriptor {
	if b.evicting != nil {
		return b.evicting.cacheDescriptor("balanced")
	}
	return b.descriptor("balanced")
}

// Stats returns the store's counters.
//
// A store the configuration made evicting reports them through [cache.Stats],
// which is where the difference between an eviction and an entry that had
// already expired is put right.
func (b *Balanced) Stats() iqkvs.Stats {
	if b.evicting != nil {
		return b.evicting.Stats()
	}
	return b.store.Stats()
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
