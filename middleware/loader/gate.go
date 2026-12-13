package loader

import (
	"context"
	"hash/maphash"
	"sync"
	"sync/atomic"
)

// This file is what stops a load from undoing a write.
//
// A load reads the source at one moment and keeps what it read at a later one,
// and a write, a delete or an invalidation made through this wrapper in
// between is newer than what the load has. Kept all the same, the older value
// replaced it, and with no freshness window the store then served it for ever;
// a miss remembered the same way hid a value the caller had just written.
//
// So a load keeps its result only if no write to the key overlapped it, and a
// write that arrives while a load is keeping one waits for that to finish. A
// write never waits for the load function.

// gateCount is how many locks the keys share, so that writes to different keys
// seldom meet. A power of two, so that a hash picks one with a mask.
const gateCount = 64

// gate is the writes and loads in progress for the keys that share it.
type gate struct {
	// done counts the writes that have finished, for any key here. It is read
	// without mu, by a read before it asks the store.
	done atomic.Uint64

	mu      sync.Mutex
	writing map[string]int
	// all is how many writes to keys nobody can name are in progress.
	all     int
	loading map[string]*loading
}

// loading is one load in progress.
type loading struct {
	// written says that a write overlapped the load.
	written bool
	// keeping is open while the load is keeping its result, and nil before.
	keeping chan struct{}
}

type gates struct {
	seed maphash.Seed
	of   [gateCount]gate
}

func newGates() *gates {
	g := &gates{seed: maphash.MakeSeed()}
	for i := range g.of {
		g.of[i].writing = map[string]int{}
		g.of[i].loading = map[string]*loading{}
	}
	return g
}

func (g *gates) at(key string) *gate {
	return &g.of[maphash.String(g.seed, key)&(gateCount-1)]
}

// write registers a write to key, which endWrite ends. It fails only where ctx
// ends while a load is keeping its result, and the write is not registered
// then.
func (g *gates) write(ctx context.Context, key string) error {
	at := g.at(key)
	if err := await(ctx, at.beginWrite(key)); err != nil {
		at.endWrite(key)
		return err
	}
	return nil
}

// writeAll registers a write to keys nobody can name, on the terms of write,
// and returns what ends it.
func (g *gates) writeAll(ctx context.Context) (end func(), err error) {
	var keeping []chan struct{}
	for i := range g.of {
		keeping = append(keeping, g.of[i].beginAll()...)
	}
	end = func() {
		for i := range g.of {
			g.of[i].endAll()
		}
	}
	for _, k := range keeping {
		if err := await(ctx, k); err != nil {
			end()
			return nil, err
		}
	}
	return end, nil
}

// await waits for a load to finish keeping its result. A nil context waits
// without one, because what to say about it is the store's to decide.
func await(ctx context.Context, keeping chan struct{}) error {
	if keeping == nil {
		return nil
	}
	var ended <-chan struct{}
	if ctx != nil {
		ended = ctx.Done()
	}
	select {
	case <-keeping:
		return nil
	case <-ended:
		return ctx.Err()
	}
}

func (g *gate) beginWrite(key string) (keeping chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.writing[key]++
	if l, ok := g.loading[key]; ok {
		l.written = true
		return l.keeping
	}
	return nil
}

func (g *gate) endWrite(key string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.writing[key]--; g.writing[key] == 0 {
		delete(g.writing, key)
	}
	g.done.Add(1)
}

func (g *gate) beginAll() (keeping []chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.all++
	for _, l := range g.loading {
		l.written = true
		if l.keeping != nil {
			keeping = append(keeping, l.keeping)
		}
	}
	return keeping
}

func (g *gate) endAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.all--
	g.done.Add(1)
}

// beginLoad registers a load of key. The single flight sees to it that there
// is one at a time.
func (g *gate) beginLoad(key string) *loading {
	g.mu.Lock()
	defer g.mu.Unlock()
	l := &loading{written: g.writing[key] > 0 || g.all > 0}
	g.loading[key] = l
	return l
}

// keep runs keep if no write has overlapped the load, and holds the writes to
// its key until it returns.
func (g *gate) keep(l *loading, keep func()) {
	g.mu.Lock()
	if l.written {
		g.mu.Unlock()
		return
	}
	l.keeping = make(chan struct{})
	g.mu.Unlock()
	defer close(l.keeping)
	keep()
}

func (g *gate) endLoad(key string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.loading, key)
}
