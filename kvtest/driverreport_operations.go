package kvtest

import (
	"context"
	"io"
	"strings"
	"time"

	"github.com/iqhive/iqkvs"
)

// namedOperation is one call the context table drives.
type namedOperation struct {
	name string
	// call performs the operation and returns its error.
	call func(ctx context.Context) error
	// stream is true for an operation that yields a sequence rather than
	// returning once, which is honoured by ending rather than by failing.
	stream bool
	// yielded reports how many entries a stream produced, which is what
	// decides whether a cancelled enumeration did work it should not have.
	yielded func() int
}

// blockingOperations returns every operation of a store that can block, in the
// shape the context table drives them.
//
// It is built from the store's own feature set rather than from a list written
// here, so a driver that implements one more optional interface is asked about
// one more operation without anybody remembering to add it.
func blockingOperations(st iqkvs.Store) []namedOperation {
	f := iqkvs.FeaturesOf(st)
	ops := []namedOperation{
		{name: "Get", call: func(ctx context.Context) error { _, _, err := st.Get(ctx, "k"); return err }},
		{name: "Set", call: func(ctx context.Context) error { return st.Set(ctx, "k", []byte("v")) }},
		{name: "Delete", call: func(ctx context.Context) error { return st.Delete(ctx, "k") }},
	}

	if r, ok := f.AppendReader(); ok {
		ops = append(ops, namedOperation{name: "Append", call: func(ctx context.Context) error {
			_, _, err := r.Append(ctx, "k", nil)
			return err
		}})
	}
	if r, ok := f.ImmutableReader(); ok {
		ops = append(ops, namedOperation{name: "GetString", call: func(ctx context.Context) error {
			_, _, err := r.GetString(ctx, "k")
			return err
		}})
	}
	if w, ok := f.StringWriter(); ok {
		ops = append(ops, namedOperation{name: "SetString", call: func(ctx context.Context) error {
			return w.SetString(ctx, "k", "v")
		}})
	}
	if w, ok := f.TTLWriter(); ok {
		ops = append(ops, namedOperation{name: "SetTTL", call: func(ctx context.Context) error {
			return w.SetTTL(ctx, "k", []byte("v"), time.Hour)
		}})
	}
	if w, ok := f.Toucher(); ok {
		ops = append(ops, namedOperation{name: "Touch", call: func(ctx context.Context) error {
			_, err := w.Touch(ctx, "k", time.Hour)
			return err
		}})
	}
	if w, ok := f.Persister(); ok {
		ops = append(ops, namedOperation{name: "Persist", call: func(ctx context.Context) error {
			_, err := w.Persist(ctx, "k")
			return err
		}})
	}
	if w, ok := f.GetToucher(); ok {
		ops = append(ops, namedOperation{name: "GetAndTouch", call: func(ctx context.Context) error {
			_, _, err := w.GetAndTouch(ctx, "k", time.Hour)
			return err
		}})
	}
	if r, ok := f.ExpirationReader(); ok {
		ops = append(ops, namedOperation{name: "Expiration", call: func(ctx context.Context) error {
			_, err := r.Expiration(ctx, "k")
			return err
		}})
	}
	if r, ok := f.Exister(); ok {
		ops = append(ops, namedOperation{name: "Exists", call: func(ctx context.Context) error {
			_, err := r.Exists(ctx, "k")
			return err
		}})
	}
	if w, ok := f.ConditionalWriter(); ok {
		ops = append(ops,
			namedOperation{name: "Create", call: func(ctx context.Context) error {
				_, err := w.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
				return err
			}},
			namedOperation{name: "Replace", call: func(ctx context.Context) error {
				_, err := w.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
				return err
			}})
	}
	if r, ok := f.VersionedReader(); ok {
		ops = append(ops, namedOperation{name: "GetVersioned", call: func(ctx context.Context) error {
			_, _, err := r.GetVersioned(ctx, "k")
			return err
		}})
	}
	if r, ok := f.NumericVersion(); ok {
		ops = append(ops, namedOperation{name: "Revision", call: func(ctx context.Context) error {
			_, _, err := r.Revision(ctx, "k")
			return err
		}})
	}
	if w, ok := f.CompareAndSwapper(); ok {
		ops = append(ops,
			namedOperation{name: "CompareAndSwap", call: func(ctx context.Context) error {
				_, _, err := w.CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
				return err
			}},
			namedOperation{name: "CompareAndDelete", call: func(ctx context.Context) error {
				_, err := w.CompareAndDelete(ctx, "k", iqkvs.Version{})
				return err
			}})
	}
	if w, ok := f.ValueCompareAndSwapper(); ok {
		ops = append(ops, namedOperation{name: "CompareAndSwapValue", call: func(ctx context.Context) error {
			_, err := w.CompareAndSwapValue(ctx, "k", []byte("old"), []byte("new"), iqkvs.WriteOptions{})
			return err
		}})
	}
	if c, ok := f.Counter(); ok {
		ops = append(ops, namedOperation{name: "Increment", call: func(ctx context.Context) error {
			_, err := c.Increment(ctx, "counter", 1, 0)
			return err
		}})
	}
	if w, ok := f.Swapper(); ok {
		ops = append(ops, namedOperation{name: "Swap", call: func(ctx context.Context) error {
			_, _, err := w.Swap(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}})
	}
	if r, ok := f.BatchReader(); ok {
		ops = append(ops, namedOperation{name: "GetMany", call: func(ctx context.Context) error {
			_, err := r.GetMany(ctx, []string{"k"}, nil)
			return err
		}})
	}
	if w, ok := f.BatchWriter(); ok {
		ops = append(ops,
			namedOperation{name: "SetMany", call: func(ctx context.Context) error {
				return w.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}})
			}},
			namedOperation{name: "DeleteMany", call: func(ctx context.Context) error {
				return w.DeleteMany(ctx, []string{"k"})
			}})
	}
	if w, ok := f.AtomicBatcher(); ok {
		ops = append(ops,
			namedOperation{name: "AtomicSetMany", call: func(ctx context.Context) error {
				return w.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}})
			}},
			namedOperation{name: "AtomicDeleteMany", call: func(ctx context.Context) error {
				return w.AtomicDeleteMany(ctx, []string{"k"})
			}})
	}
	if w, ok := f.Transactor(); ok {
		ops = append(ops, namedOperation{name: "Txn", call: func(ctx context.Context) error {
			return w.Txn(ctx, func(iqkvs.Tx) error { return nil })
		}})
	}
	if im, ok := f.Imager(); ok {
		ops = append(ops,
			namedOperation{name: "SaveImage", call: func(ctx context.Context) error {
				return im.SaveImage(ctx, io.Discard)
			}},
			// The image offered here is empty. A store that honours the
			// context refuses before it reads anything, and one that does not
			// reaches a reader holding nothing, which the portable API contract says leaves
			// the store as it was, so the table can ask this question without
			// destroying the store it is asking about.
			namedOperation{name: "LoadImage", call: func(ctx context.Context) error {
				return im.LoadImage(ctx, strings.NewReader(""))
			}})
	}
	if r, ok := f.Viewer(); ok {
		ops = append(ops, namedOperation{name: "View", call: func(ctx context.Context) error {
			_, err := r.View(ctx, "k", func([]byte) error { return nil })
			return err
		}})
	}
	if r, ok := f.Sizer(); ok {
		ops = append(ops,
			namedOperation{name: "Len", call: func(ctx context.Context) error { _, err := r.Len(ctx); return err }},
			namedOperation{name: "Bytes", call: func(ctx context.Context) error { _, err := r.Bytes(ctx); return err }})
	}
	if w, ok := f.Clearer(); ok {
		ops = append(ops, namedOperation{name: "Clear", call: func(ctx context.Context) error { return w.Clear(ctx) }})
	}
	if w, ok := f.Flusher(); ok {
		ops = append(ops, namedOperation{name: "Flush", call: func(ctx context.Context) error { return w.Flush(ctx) }})
	}
	if w, ok := f.PrefixDeleter(); ok {
		ops = append(ops, namedOperation{name: "DeletePrefix", call: func(ctx context.Context) error {
			return w.DeletePrefix(ctx, "driver-report/")
		}})
	}
	if r, ok := f.PrefixCounter(); ok {
		ops = append(ops, namedOperation{name: "LenPrefix", call: func(ctx context.Context) error {
			_, err := r.LenPrefix(ctx, "driver-report/")
			return err
		}})
	}
	if p, ok := f.Pinger(); ok {
		ops = append(ops, namedOperation{name: "Ping", call: func(ctx context.Context) error { return p.Ping(ctx) }})
	}
	if sc, ok := f.Scanner(); ok {
		ops = append(ops, streamOperation("Scan", func(ctx context.Context, count *int) error {
			for _, err := range sc.Scan(ctx, iqkvs.ScanOptions{Limit: 1}) {
				if err != nil {
					return err
				}
				*count++
			}
			return nil
		}), streamOperation("Keys", func(ctx context.Context, count *int) error {
			for _, err := range sc.Keys(ctx, iqkvs.ScanOptions{Limit: 1}) {
				if err != nil {
					return err
				}
				*count++
			}
			return nil
		}))
	}
	if it, ok := f.IteratorScanner(); ok {
		ops = append(ops, namedOperation{name: "NewIterator", call: func(ctx context.Context) error {
			iter, err := it.NewIterator(ctx, iqkvs.ScanOptions{Limit: 1})
			if err != nil {
				return err
			}
			defer iter.Close()
			if iter.Next(ctx) {
				return iter.Err()
			}
			return iter.Err()
		}})
	}
	if w, ok := f.Watcher(); ok {
		ops = append(ops, streamOperation("Watch", func(ctx context.Context, count *int) error {
			for _, err := range w.Watch(ctx, iqkvs.WatchOptions{}) {
				if err != nil {
					return err
				}
				*count++
				return nil
			}
			return nil
		}))
	}
	return ops
}

// streamOperation wraps an enumeration so that the table can count what it
// yielded as well as what it returned.
func streamOperation(name string, fn func(ctx context.Context, count *int) error) namedOperation {
	count := 0
	return namedOperation{
		name:    name,
		stream:  true,
		call:    func(ctx context.Context) error { return fn(ctx, &count) },
		yielded: func() int { return count },
	}
}
