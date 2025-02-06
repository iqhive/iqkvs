package sqlkvtest

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// walBound is the most the write-ahead log may hold after item 9's writes:
// a quarter of the 64 MiB journal_size_limit, and four times the 4 MiB the
// default autocheckpoint of 1,000 pages lets it reach between checkpoints.
// Writes that never checkpoint, because a reader keeps the snapshot a
// checkpoint must wait for, grow it past 80 MiB.
const walBound = 16 << 20

// item09WAL is item 9: the WAL bound after 20,000 writes interleaved with
// reader Gets, and read-your-write across connections.
//
// SQLite resets the WAL only when no reader holds a snapshot of an older
// part of it, and a reader holds one for as long as a statement is left
// stepped and not reset. So the writes run beside readers that never stop
// reading, which is when a statement left open keeps the log growing; and
// every write is read back at once by another goroutine, on whichever reader
// it gets, which a reader still holding an older snapshot reads stale.
func item09WAL(t *testing.T, s Subject) {
	if s.Engine != sqlkv.EngineSQLite {
		t.Skip("item 9: SQLite's write-ahead log")
	}
	if s.Hooks.WALBytes == nil {
		t.Skip("item 9: the subject supplies no WALBytes hook")
	}
	st, _ := s.open(t)
	ctx := testutil.CleanupContext(t)
	const (
		writes  = 20000
		writers = 4
		readers = 4
		keys    = 2000
	)
	value := make([]byte, 200)
	key := func(i int) string { return fmt.Sprintf("item09-%05d", i%keys) }
	var (
		wg         sync.WaitGroup
		done       atomic.Bool
		stale, ops atomic.Int64
		failed     atomic.Value
	)
	fail := func(err error) {
		failed.CompareAndSwap(nil, err)
		done.Store(true)
	}
	for r := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := r; !done.Load(); i += readers {
				if _, _, err := st.Get(ctx, key(i)); err != nil {
					fail(err)
					return
				}
			}
		}()
	}
	var next atomic.Int64
	var writersWG sync.WaitGroup
	for range writers {
		writersWG.Add(1)
		go func() {
			defer writersWG.Done()
			buf := make([]byte, len(value)+8)
			for {
				i := int(next.Add(1)) - 1
				if i >= writes || done.Load() {
					return
				}
				v := fmt.Appendf(buf[:0], "%08d", i)
				v = append(v, value...)
				if err := st.Set(ctx, key(i), v); err != nil {
					fail(err)
					return
				}
				// Read your write, on a reader.
				got, found, err := st.Get(ctx, key(i))
				if err != nil {
					fail(err)
					return
				}
				ops.Add(1)
				if !found || len(got) < 8 || string(got[:8]) < string(v[:8]) {
					stale.Add(1)
				}
			}
		}()
	}
	writersWG.Wait()
	done.Store(true)
	wg.Wait()
	if err, _ := failed.Load().(error); err != nil {
		t.Fatalf("item 9: an operation beside the writes failed: %v", err)
	}
	if n := stale.Load(); n > 0 {
		t.Errorf("item 9: %d of %d reads after a write on another connection read an older value", n, ops.Load())
	}
	if wal := s.Hooks.WALBytes(t, st); wal > walBound {
		t.Errorf("item 9: after %d writes beside readers the WAL holds %d bytes; the bound is %d", writes, wal, walBound)
	}
}
