package firestore_test

import (
	"context"
	"encoding/hex"
	"iter"
	"maps"
	"strings"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
)

// hexKeys is a store over a raw-key store that turns every key K into the raw
// key "r" followed by K in lowercase hexadecimal, so that the conformance
// suite, whose keys are any bytes and contain '/', runs over the raw store:
// its masked writes, the encoding byte in w and the count over the raw space.
//
// What it leaves out is everything the mapping makes regular. The driver only
// ever sees keys of ASCII [0-9a-f] after "r", at most 1499 bytes, and every
// scan reaches it with a Prefix of at least "r", which is a valid ID with a
// bounded end: the unbounded scan from NUL, bounds that are not valid IDs,
// bounds widened on the server, non-ASCII order and the raw key rules are
// never exercised through it. raw_test.go's own tests cover those against a
// model (see TestConformanceRawKeys).
//
// The mapping keeps byte order and prefixes, because two hexadecimal digits
// stand for each byte and the digits are in ASCII order, and it gives the empty
// key the raw key "r". It claims binary and empty keys itself, which the raw
// store does not offer, and publishes the longest key whose mapping fits a
// document ID. It is test code: the suite holds the driver, and this only
// translates keys.
type hexKeys struct {
	s    *firestore.Store
	desc iqkvs.Descriptor
}

// rawKeyFor is the raw key a key is stored under.
func rawKeyFor(key string) string { return "r" + hex.EncodeToString([]byte(key)) }

// keyFor is the key a raw key stores, and false for one this mapping never
// writes.
func keyFor(raw string) (string, bool) {
	body, ok := strings.CutPrefix(raw, "r")
	if !ok {
		return "", false
	}
	b, err := hex.DecodeString(body)
	if err != nil || hex.EncodeToString(b) != body {
		return "", false
	}
	return string(b), true
}

func newHexKeys(s *firestore.Store) *hexKeys {
	d := s.Descriptor()
	d.Implementation = "hex keys over " + d.Implementation
	d.Capabilities |= iqkvs.CapBinaryKey | iqkvs.CapEmptyKey
	d.Support = maps.Clone(d.Support)
	d.Support[iqkvs.CapBinaryKey] = iqkvs.Native
	d.Support[iqkvs.CapEmptyKey] = iqkvs.Native
	// One byte of prefix and two digits a byte in a 1500-byte ID.
	d.Limits.MaxKeyBytes = (d.Limits.MaxKeyBytes - 1) / 2
	// The raw store counts a batch's mapped keys, each one byte more than
	// twice the key, against its limit.
	d.Limits.MaxBatchBytes -= d.Limits.MaxBatchOps * (d.Limits.MaxKeyBytes + 1)
	d.Notes = append(append([]string(nil), d.Notes...), "test wrapper: every key K is the raw key \"r\" and K in lowercase hexadecimal")
	return &hexKeys{s: s, desc: d}
}

func rawKeysFor(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = rawKeyFor(k)
	}
	return out
}

func rawItemsFor(items []iqkvs.SetItem) []iqkvs.SetItem {
	out := make([]iqkvs.SetItem, len(items))
	for i, it := range items {
		it.Key = rawKeyFor(it.Key)
		out[i] = it
	}
	return out
}

// rawScan maps a scan's bounds: a prefix of the keys is a prefix of their
// mappings, and so are the bounds, and the empty prefix becomes "r", which
// keeps every scan to the keys this mapping writes.
func rawScan(o iqkvs.ScanOptions) iqkvs.ScanOptions {
	o.Prefix = rawKeyFor(o.Prefix)
	if o.Start != "" {
		o.Start = rawKeyFor(o.Start)
	}
	if o.End != "" {
		o.End = rawKeyFor(o.End)
	}
	return o
}

func (h *hexKeys) Descriptor() iqkvs.Descriptor { return h.desc }
func (h *hexKeys) String() string               { return "hex keys over " + h.s.String() }
func (h *hexKeys) Close() error                 { return h.s.Close() }
func (h *hexKeys) Ping(ctx context.Context) error {
	return h.s.Ping(ctx)
}

func (h *hexKeys) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return h.s.Get(ctx, rawKeyFor(key))
}

func (h *hexKeys) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	return h.s.Append(ctx, rawKeyFor(key), dst)
}

func (h *hexKeys) Exists(ctx context.Context, key string) (bool, error) {
	return h.s.Exists(ctx, rawKeyFor(key))
}

func (h *hexKeys) Set(ctx context.Context, key string, value []byte) error {
	return h.s.Set(ctx, rawKeyFor(key), value)
}

func (h *hexKeys) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return h.s.SetTTL(ctx, rawKeyFor(key), value, ttl)
}

func (h *hexKeys) Delete(ctx context.Context, key string) error {
	return h.s.Delete(ctx, rawKeyFor(key))
}

func (h *hexKeys) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return h.s.Create(ctx, rawKeyFor(key), value, o)
}

func (h *hexKeys) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return h.s.Replace(ctx, rawKeyFor(key), value, o)
}

func (h *hexKeys) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	return h.s.GetVersioned(ctx, rawKeyFor(key))
}

func (h *hexKeys) Revision(ctx context.Context, key string) (uint64, bool, error) {
	return h.s.Revision(ctx, rawKeyFor(key))
}

func (h *hexKeys) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	return h.s.CompareAndSwap(ctx, rawKeyFor(key), expected, replacement, o)
}

func (h *hexKeys) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	return h.s.CompareAndDelete(ctx, rawKeyFor(key), expected)
}

func (h *hexKeys) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	return h.s.CompareAndSwapValue(ctx, rawKeyFor(key), old, replacement, o)
}

func (h *hexKeys) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	return h.s.Swap(ctx, rawKeyFor(key), value, o)
}

func (h *hexKeys) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	return h.s.Increment(ctx, rawKeyFor(key), delta, ttl)
}

func (h *hexKeys) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return h.s.Touch(ctx, rawKeyFor(key), ttl)
}

func (h *hexKeys) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	return h.s.GetAndTouch(ctx, rawKeyFor(key), ttl)
}

func (h *hexKeys) Persist(ctx context.Context, key string) (bool, error) {
	return h.s.Persist(ctx, rawKeyFor(key))
}

func (h *hexKeys) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	return h.s.Expiration(ctx, rawKeyFor(key))
}

func (h *hexKeys) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	out, err := h.s.GetMany(ctx, rawKeysFor(keys), dst)
	for i := range out {
		if i < len(keys) {
			out[i].Key = keys[i]
		}
	}
	return out, err
}

func (h *hexKeys) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return h.s.SetMany(ctx, rawItemsFor(items))
}

func (h *hexKeys) DeleteMany(ctx context.Context, keys []string) error {
	return h.s.DeleteMany(ctx, rawKeysFor(keys))
}

func (h *hexKeys) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return h.s.AtomicSetMany(ctx, rawItemsFor(items))
}

func (h *hexKeys) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return h.s.AtomicDeleteMany(ctx, rawKeysFor(keys))
}

func (h *hexKeys) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for e, err := range h.s.Scan(ctx, rawScan(o)) {
			if err == nil {
				k, ok := keyFor(e.Key)
				if !ok {
					err = iqkvs.ErrCorrupt
				}
				e.Key = k
			}
			if !yield(e, err) || err != nil {
				return
			}
		}
	}
}

func (h *hexKeys) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for raw, err := range h.s.Keys(ctx, rawScan(o)) {
			var k string
			if err == nil {
				var ok bool
				if k, ok = keyFor(raw); !ok {
					err = iqkvs.ErrCorrupt
				}
			}
			if !yield(k, err) || err != nil {
				return
			}
		}
	}
}

func (h *hexKeys) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	it, err := h.s.NewIterator(ctx, rawScan(o))
	if err != nil {
		return nil, err
	}
	return hexIterator{it}, nil
}

type hexIterator struct{ iqkvs.Iterator }

func (it hexIterator) Key() string {
	k, _ := keyFor(it.Iterator.Key())
	return k
}

func (h *hexKeys) Len(ctx context.Context) (int64, error)   { return h.s.Len(ctx) }
func (h *hexKeys) Bytes(ctx context.Context) (int64, error) { return h.s.Bytes(ctx) }

func (h *hexKeys) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	return h.s.Txn(ctx, func(tx iqkvs.Tx) error { return fn(hexTx{tx}) })
}

// hexTx maps a transaction's keys, and keeps the driver's handle's Context
// method, through which a nested transaction is refused.
type hexTx struct{ tx iqkvs.Tx }

func (t hexTx) Get(key string) ([]byte, bool, error) { return t.tx.Get(rawKeyFor(key)) }
func (t hexTx) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	return t.tx.Set(rawKeyFor(key), value, o)
}
func (t hexTx) Delete(key string) error { return t.tx.Delete(rawKeyFor(key)) }
func (t hexTx) Context() context.Context {
	if c, ok := t.tx.(interface{ Context() context.Context }); ok {
		return c.Context()
	}
	return context.Background()
}
