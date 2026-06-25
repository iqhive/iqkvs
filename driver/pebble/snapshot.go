package pebble

import (
	"context"
	"errors"
	"iter"
	"sync"
	"time"

	pdb "github.com/cockroachdb/pebble/v2"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
)

// Snapshot is a point-in-time view of a store, from a Pebble snapshot. Every
// read through it sees the store as it was when [Store.Snapshot] returned,
// whatever is written after, and judges expiry at that instant too, so a key
// that was live then is live in the view for as long as the view is open.
//
// It holds Pebble's snapshot open, which keeps every record written over since
// from being compacted away: close it when done. The store's Close releases it
// if it has not been, after which every call returns ErrClosed.
type Snapshot struct {
	store *Store
	snap  *pdb.Snapshot
	at    time.Time

	// mu orders reads against Close, as the store's own lock orders its
	// operations against the store's Close: Pebble's snapshot must not close
	// under an iterator reading from it.
	mu     sync.RWMutex
	closed bool
}

// Snapshot takes a point-in-time view of the store.
func (s *Store) Snapshot(ctx context.Context) (*Snapshot, error) {
	if err := s.precheck(ctx, iqkvs.OpScan); err != nil {
		return nil, err
	}
	snap, err := s.snapshot(iqkvs.OpScan)
	if err != nil {
		return nil, err
	}
	return &Snapshot{store: s, snap: snap, at: s.now()}, nil
}

// Get returns the value stored under key as of the snapshot, copied.
func (v *Snapshot) Get(ctx context.Context, key string) ([]byte, bool, error) {
	s := v.store
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	if err := v.enter(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	defer v.leave()
	raw, closer, err := v.snap.Get(dataKey(key))
	if errors.Is(err, pdb.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, s.classify(iqkvs.OpGet, err)
	}
	defer closer.Close()
	rec, err := envelope.Decode(raw)
	if err != nil {
		return nil, false, s.classify(iqkvs.OpGet, err)
	}
	if !rec.Live(v.at) {
		return nil, false, nil
	}
	return clone(rec.Value), true, nil
}

// Scan enumerates the snapshot's entries as [Store.Scan] does the store's.
// Consistent is implied: a snapshot has nothing else to offer.
func (v *Snapshot) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := v.store.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		admit := func() (pdb.Reader, func(), error) {
			if err := v.enter(context.Background(), iqkvs.OpScan); err != nil {
				return nil, nil, err
			}
			return v.snap, v.leave, nil
		}
		v.store.walk(ctx, admit, v.at, o, o.Values, func(key []byte, rec envelope.Record, _ int) bool {
			return yield(iqkvs.ScanEntry{Key: string(key), Value: rec.Value, Version: versionOf(rec)}, nil)
		}, func(err error) { yield(iqkvs.ScanEntry{}, err) })
	}
}

// Close releases the snapshot. It is safe to call more than once, from any
// goroutine, and after the store has closed; a read in progress finishes
// first.
func (v *Snapshot) Close() error {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	v.mu.Unlock()
	v.store.release(v.snap)
	return nil
}

// enter admits a read: the store's read lock, then the snapshot's, refusing a
// closed store or a closed snapshot.
func (v *Snapshot) enter(ctx context.Context, op iqkvs.Operation) error {
	if err := v.store.enter(ctx, op); err != nil {
		return err
	}
	v.mu.RLock()
	if v.closed {
		v.mu.RUnlock()
		v.store.leave()
		return driverutil.Closed(op, driverName)
	}
	return nil
}

// leave ends what enter began.
func (v *Snapshot) leave() {
	v.mu.RUnlock()
	v.store.leave()
}
