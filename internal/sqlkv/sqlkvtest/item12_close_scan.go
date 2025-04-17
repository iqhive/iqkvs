package sqlkvtest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// item12CloseScan is item 12 (Scan): Close called inside a Scan loop.
//
// The walk holds no connection across the caller's loop, except a
// consistent walk, which holds one for its snapshot. Either way Close inside
// the loop must return at once, the entries already yielded must be intact,
// and the walk must end: a plain walk reads no page after Close, so the page
// it asks for next is refused with ErrClosed; a consistent walk may finish
// from the snapshot it holds, and if it stops it says ErrClosed and nothing
// vaguer. Afterwards every operation is ErrClosed, the store holds no
// connection, and a store opened again over the same database is not kept
// out by anything the closed one held (Hooks.Reopen).
func item12CloseScan(t *testing.T, s Subject) {
	for _, c := range []struct {
		name             string
		values, keysOnly bool
		consistent       bool
	}{
		{name: "Scan", values: true},
		{name: "Keys", keysOnly: true},
		{name: "ScanConsistent", values: true, consistent: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			st, _ := s.open(t)
			sc, ok := iqkvs.FeaturesOf(st).Scanner()
			if !ok {
				t.Skip("item 12: the store offers no scan")
			}
			if c.consistent && !iqkvs.Inspect(st).Capabilities.Has(iqkvs.CapConsistentScan) {
				t.Skip("item 12: the store does not publish consistent_scan")
			}
			ctx := t.Context()
			const n = 8
			key := func(i int) string { return fmt.Sprintf("item12-%02d", i) }
			for i := range n {
				if err := st.Set(ctx, key(i), []byte(key(i))); err != nil {
					t.Fatal(err)
				}
			}
			o := iqkvs.ScanOptions{Prefix: "item12-", Unbounded: true, BatchSize: 1, Values: c.values, Consistent: c.consistent}
			type result struct {
				after   int
				err     error
				closeIn error
				bad     string
			}
			done := make(chan result, 1)
			go func() {
				var r result
				i, closed := 0, false
				check := func(k string, v []byte, err error) bool {
					if err != nil {
						r.err = err
						return false
					}
					if closed {
						r.after++
					}
					if k != key(i) || (c.values && string(v) != k) {
						r.bad = fmt.Sprintf("entry %d is %q", i, k)
					}
					i++
					if i == 2 && !closed {
						closed = true
						r.closeIn = iqkvs.Close(st)
					}
					return true
				}
				switch {
				case c.keysOnly:
					for k, err := range sc.Keys(ctx, o) {
						if !check(k, nil, err) {
							break
						}
					}
				default:
					for e, err := range sc.Scan(ctx, o) {
						if !check(e.Key, e.Value, err) {
							break
						}
					}
				}
				done <- r
			}()
			var r result
			select {
			case r = <-done:
			case <-time.After(30 * time.Second):
				t.Fatal("item 12: a walk with Close inside its loop did not end")
			}
			if r.closeIn != nil {
				t.Errorf("item 12: Close inside the walk: %v", r.closeIn)
			}
			if r.bad != "" {
				t.Errorf("item 12: the walk yielded a wrong entry around Close: %s", r.bad)
			}
			switch {
			case c.consistent:
				if r.err != nil && !errors.Is(r.err, iqkvs.ErrClosed) {
					t.Errorf("item 12: a consistent walk stopped by Close says %v, not ErrClosed", r.err)
				}
				if r.err == nil && r.after != n-2 {
					t.Errorf("item 12: a consistent walk that went on after Close yielded %d of the %d entries left", r.after, n-2)
				}
			default:
				if !errors.Is(r.err, iqkvs.ErrClosed) {
					t.Errorf("item 12: the page asked for after Close: %v, want ErrClosed", r.err)
				}
				if r.after != 0 {
					t.Errorf("item 12: a plain walk of one-row pages yielded %d entries after Close", r.after)
				}
			}
			if _, _, err := st.Get(context.Background(), key(0)); !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("item 12: Get after Close inside a walk: %v, want ErrClosed", err)
			}
			if oc, ok := st.(interface{ OpenConnections() int }); ok && !s.Borrowed {
				deadline := time.Now().Add(5 * time.Second)
				for oc.OpenConnections() > 0 && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				if got := oc.OpenConnections(); got > 0 {
					t.Errorf("item 12: the store holds %d connections after the walk Close stopped", got)
				}
			}
			if s.Hooks.Reopen != nil {
				again := s.Hooks.Reopen(t, st)
				if _, found, err := again.Get(ctx, key(0)); err != nil || !found {
					t.Errorf("item 12: the store opened again after Close inside a walk: found=%v err=%v", found, err)
				}
			}
		})
	}
}
