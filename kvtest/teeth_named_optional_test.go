package kvtest_test

import (
	"bytes"
	"context"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"io"
	"iter"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The stores below each get something optional wrong in a way a real driver
// could: a capability they claim, a limit they publish, or the default expiry
// the run declares. Some carry their defect in more than one method:
// prefixAsAString and prefixOfNothingFails in a prefix's delete and its count,
// scanWithoutValues in Scan and its iterator, and batchLimitNotKept and
// batchLimitWrongError in several batch operations, where batchLimitWrongError
// also carries a second defect, in SetMany alone. Everything else they answer
// as the model does. One is not broken: lenPrefixUnknown, which withdraws the
// claim to exact counts and which the suite must pass. lenPrefixNegative,
// built on it, is broken.

// expiryKept keeps the expiry a key already has when it is written again with
// an expiry, the way a store whose expiring write only sets an expiry on a key
// that has none does.
type expiryKept struct{ broken }

func (s expiryKept) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	info, err := s.Expiration(ctx, key)
	if err != nil {
		return err
	}
	if info.State == iqkvs.ExpirationScheduled {
		_, err := s.Replace(ctx, key, value, iqkvs.WriteOptions{PreserveTTL: true})
		return err
	}
	return s.Model.SetTTL(ctx, key, value, ttl)
}

// absentHasNoExpiry reports a key that is not there as a key that never
// expires, which is the answer a store reading "no expiry recorded" as
// "persistent" gives.
type absentHasNoExpiry struct{ broken }

func (s absentHasNoExpiry) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	info, err := s.Model.Expiration(ctx, key)
	if err == nil && info.State == iqkvs.ExpirationMissing {
		info.State = iqkvs.ExpirationPersistent
	}
	return info, err
}

// persistentHasAnExpiry reports a key that never expires as due to expire in
// an hour, which is the answer a store that reports a default where it has no
// expiry gives.
type persistentHasAnExpiry struct{ broken }

func (s persistentHasAnExpiry) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	info, err := s.Model.Expiration(ctx, key)
	if err == nil && info.State == iqkvs.ExpirationPersistent {
		info = iqkvs.ExpirationInfo{State: iqkvs.ExpirationScheduled, Remaining: time.Hour}
	}
	return info, err
}

// remainingInTheWrongUnit reports the time left in milliseconds read as
// seconds, the way a store converting a backend's millisecond count with the
// wrong multiplier does.
type remainingInTheWrongUnit struct{ broken }

func (s remainingInTheWrongUnit) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	info, err := s.Model.Expiration(ctx, key)
	info.Remaining *= 1000
	return info, err
}

// getAndTouchNoValue touches the key and hands back nothing.
type getAndTouchNoValue struct{ broken }

func (s getAndTouchNoValue) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	_, found, err := s.Model.GetAndTouch(ctx, key, ttl)
	return nil, found, err
}

// createDoesNothing reports every create as not made.
type createDoesNothing struct{ broken }

func (createDoesNothing) Create(ctx context.Context, _ string, _ []byte, _ iqkvs.WriteOptions) (bool, error) {
	return false, ctx.Err()
}

// conditionIsAnError reports a create over a key that is there as an error,
// the way a store passing a backend's "precondition failed" through does.
type conditionIsAnError struct{ broken }

var errPrecondition = errors.New("teeth: precondition failed")

func (s conditionIsAnError) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	created, err := s.Model.Create(ctx, key, value, o)
	if err == nil && !created {
		return false, errPrecondition
	}
	return created, err
}

// replaceNeverReplaces reports every replace as not made.
type replaceNeverReplaces struct{ broken }

func (replaceNeverReplaces) Replace(ctx context.Context, _ string, _ []byte, _ iqkvs.WriteOptions) (bool, error) {
	return false, ctx.Err()
}

// zeroVersion reads every key at the zero version, which is the version that
// denotes a key that is not there.
type zeroVersion struct{ broken }

func (s zeroVersion) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	vv, found, err := s.Model.GetVersioned(ctx, key)
	vv.Version = iqkvs.Version{}
	return vv, found, err
}

// swapReturnsZeroVersion makes the swap and reports the zero version as the one
// it made.
type swapReturnsZeroVersion struct{ broken }

func (s swapReturnsZeroVersion) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	value []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	swapped, _, err := s.Model.CompareAndSwap(ctx, key, expected, value, o)
	return swapped, iqkvs.Version{}, err
}

// staleVersionIsAnError reports a swap against a stale version as an error
// rather than as a swap not made.
type staleVersionIsAnError struct{ broken }

func (s staleVersionIsAnError) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	value []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	swapped, next, err := s.Model.CompareAndSwap(ctx, key, expected, value, o)
	if err == nil && !swapped {
		return false, next, errPrecondition
	}
	return swapped, next, err
}

// deleteIgnoresTheVersion deletes whatever version it is given.
type deleteIgnoresTheVersion struct{ broken }

func (s deleteIgnoresTheVersion) CompareAndDelete(ctx context.Context, key string, _ iqkvs.Version) (bool, error) {
	found, err := s.Exists(ctx, key)
	if err != nil || !found {
		return false, err
	}
	return true, s.Delete(ctx, key)
}

// deleteNeverDeletes refuses every conditional delete, the current version's
// included.
type deleteNeverDeletes struct{ broken }

func (deleteNeverDeletes) CompareAndDelete(ctx context.Context, _ string, _ iqkvs.Version) (bool, error) {
	return false, ctx.Err()
}

// revisionsRepeat reports the same revision for every write.
type revisionsRepeat struct{ broken }

func (s revisionsRepeat) Revision(ctx context.Context, key string) (uint64, bool, error) {
	_, found, err := s.Model.Revision(ctx, key)
	if !found {
		return 0, found, err
	}
	return 1, found, err
}

// emptyOldMatchesAbsent reads an old value of no bytes as a request for the key
// to be absent, which is what driver/file did with a nil one.
type emptyOldMatchesAbsent struct{ broken }

func (s emptyOldMatchesAbsent) CompareAndSwapValue(ctx context.Context, key string, old, value []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	if len(old) == 0 {
		return s.Create(ctx, key, value, o)
	}
	return s.Model.CompareAndSwapValue(ctx, key, old, value, o)
}

// valueSwapIgnoresTheOld swaps whatever the key holds.
type valueSwapIgnoresTheOld struct{ broken }

func (s valueSwapIgnoresTheOld) CompareAndSwapValue(ctx context.Context, key string, _, value []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	return s.Replace(ctx, key, value, o)
}

// valueSwapNeverSwaps refuses every swap against an old value holding bytes, a
// matching one included, and swaps against an old value of no bytes as the
// model does.
type valueSwapNeverSwaps struct{ broken }

func (s valueSwapNeverSwaps) CompareAndSwapValue(ctx context.Context, key string, old, value []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	if len(old) == 0 {
		return s.Model.CompareAndSwapValue(ctx, key, old, value, o)
	}
	return false, ctx.Err()
}

// incrementReturnsTheOld returns the counter as it was before the addition,
// the way a store reading the counter and then adding to it does.
type incrementReturnsTheOld struct{ broken }

func (s incrementReturnsTheOld) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	n, err := s.Model.Increment(ctx, key, delta, ttl)
	return n - delta, err
}

// nonIntegerIsReset starts a counter again from nothing when what the key holds
// is not a number, destroying what was there.
type nonIntegerIsReset struct{ broken }

func (s nonIntegerIsReset) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	n, err := s.Model.Increment(ctx, key, delta, ttl)
	if errors.Is(err, iqkvs.ErrNotAnInteger) {
		if err := s.Delete(ctx, key); err != nil {
			return 0, err
		}
		return s.Model.Increment(ctx, key, delta, ttl)
	}
	return n, err
}

// overflowWraps lets a counter wrap around past the 64-bit maximum.
type overflowWraps struct{ broken }

func (s overflowWraps) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	n, err := s.Model.Increment(ctx, key, delta, ttl)
	if errors.Is(err, iqkvs.ErrOverflow) {
		current, cerr := s.Model.Increment(ctx, key, 0, ttl)
		if cerr != nil {
			return 0, cerr
		}
		wrapped := current + delta
		return wrapped, s.Set(ctx, key, []byte(strconv.FormatInt(wrapped, 10)))
	}
	return n, err
}

// swapInventsAPrevious reports an empty previous value for a key that was not
// there.
type swapInventsAPrevious struct{ broken }

func (s swapInventsAPrevious) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	prev, found, err := s.Model.Swap(ctx, key, value, o)
	if err == nil && !found {
		return []byte{}, true, nil
	}
	return prev, found, err
}

// getManySorted answers a batch in key order rather than in the order it was
// asked, the way a store reading a sorted backend response back does.
type getManySorted struct{ broken }

func (s getManySorted) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	return s.Model.GetMany(ctx, sorted, dst)
}

// getManyNoValues reports every key of a batch as found or not, with no value.
type getManyNoValues struct{ broken }

func (s getManyNoValues) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	out, err := s.Model.GetMany(ctx, keys, dst)
	for i := len(dst); i < len(out); i++ {
		out[i].Value = nil
	}
	return out, err
}

// getManyAnswersOnce answers a key asked for twice in one batch only the first
// time, the way a store that deduplicates the keys it sends does when it
// forgets to fan the answer back out.
type getManyAnswersOnce struct{ broken }

func (s getManyAnswersOnce) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	out, err := s.Model.GetMany(ctx, keys, dst)
	seen := map[string]bool{}
	for i := len(dst); i < len(out); i++ {
		if seen[out[i].Key] {
			out[i].Found, out[i].Value = false, nil
		}
		seen[out[i].Key] = true
	}
	return out, err
}

// getManyOwnBuffer answers into a slice of its own, whatever it was given.
type getManyOwnBuffer struct{ broken }

func (s getManyOwnBuffer) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	out, err := s.Model.GetMany(ctx, keys, nil)
	return append(slices.Clone(dst), out...), err
}

// setManyDropsTheLast writes every item of a batch of two or more but the
// last, and a batch of one whole.
type setManyDropsTheLast struct{ broken }

func (s setManyDropsTheLast) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if len(items) > 1 {
		items = items[:len(items)-1]
	}
	return s.Model.SetMany(ctx, items)
}

// deleteManyDoesNothing reports a batch delete it did not make.
type deleteManyDoesNothing struct{ broken }

func (deleteManyDoesNothing) DeleteMany(ctx context.Context, _ []string) error { return ctx.Err() }

// atomicDeleteDoesNothing reports an indivisible batch delete it did not make.
type atomicDeleteDoesNothing struct{ broken }

func (atomicDeleteDoesNothing) AtomicDeleteMany(ctx context.Context, _ []string) error {
	return ctx.Err()
}

// atomicSkipsTheInvalid writes the valid items of an indivisible batch and
// leaves out the rest, reporting success.
type atomicSkipsTheInvalid struct{ broken }

func (s atomicSkipsTheInvalid) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	var valid []iqkvs.SetItem
	for _, it := range items {
		if it.TTL >= 0 {
			valid = append(valid, it)
		}
	}
	return s.Model.AtomicSetMany(ctx, valid)
}

// scanWithoutValues yields no value through Scan and through its iterator,
// whether or not one was asked for.
type scanWithoutValues struct{ broken }

func (s scanWithoutValues) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	inner := s.Model.Scan(ctx, o)
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for e, err := range inner {
			e.Value = nil
			if !yield(e, err) {
				return
			}
		}
	}
}

func (s scanWithoutValues) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(s.Scan(ctx, o)), nil
}

// keysYieldNothing answers every walk through Keys with nothing.
type keysYieldNothing struct{ broken }

func (keysYieldNothing) Keys(context.Context, iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(func(string, error) bool) {}
}

// keysReversed yields a walk through Keys backwards while publishing a
// bytewise order.
type keysReversed struct{ broken }

func (s keysReversed) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	var keys []string
	var failed error
	for k, err := range s.Model.Keys(ctx, o) {
		if err != nil {
			failed = err
			break
		}
		keys = append(keys, k)
	}
	slices.Reverse(keys)
	return func(yield func(string, error) bool) {
		for _, k := range keys {
			if !yield(k, nil) {
				return
			}
		}
		if failed != nil {
			yield("", failed)
		}
	}
}

// iteratorYieldsNothing creates iterators that end at once, without an error.
type iteratorYieldsNothing struct{ broken }

func (iteratorYieldsNothing) NewIterator(_ context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(func(func(iqkvs.ScanEntry, error) bool) {}), nil
}

// iteratorCloseFails creates iterators whose Close fails.
type iteratorCloseFails struct{ broken }

func (s iteratorCloseFails) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	it, err := s.Model.NewIterator(ctx, o)
	if err != nil {
		return nil, err
	}
	return closeFailsIterator{it}, nil
}

type closeFailsIterator struct{ iqkvs.Iterator }

func (it closeFailsIterator) Close() error {
	_ = it.Iterator.Close()
	return errors.New("teeth: the cursor could not be released")
}

// lenCountsNothing claims an exact count and counts nothing.
type lenCountsNothing struct{ broken }

func (lenCountsNothing) Len(ctx context.Context) (int64, error) { return 0, ctx.Err() }

// bytesFails counts entries and fails to count bytes.
type bytesFails struct{ broken }

func (bytesFails) Bytes(context.Context) (int64, error) { return 0, errReadRefused }

// clearCloses clears the store by closing it, which leaves nothing to write to.
type clearCloses struct{ broken }

func (s clearCloses) Clear(ctx context.Context) error {
	if err := s.Model.Clear(ctx); err != nil {
		return err
	}
	return s.Close()
}

// viewCallsBackOnAMiss calls the callback for a key that is not there.
type viewCallsBackOnAMiss struct{ broken }

func (s viewCallsBackOnAMiss) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	found, err := s.Model.View(ctx, key, fn)
	if err == nil && !found {
		return false, fn(nil)
	}
	return found, err
}

// viewSeesNothing calls the callback with no bytes, whatever the key holds.
type viewSeesNothing struct{ broken }

func (s viewSeesNothing) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	return s.Model.View(ctx, key, func([]byte) error { return fn(nil) })
}

// txnAppliesAsItGoes makes each write of a transaction as it is asked for, so
// that a transaction that fails part way leaves its first writes behind.
type txnAppliesAsItGoes struct{ broken }

func (s txnAppliesAsItGoes) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	return fn(directTx{ctx: ctx, st: s.Model})
}

// directTx is a transaction that is not one: every call goes to the store.
type directTx struct {
	ctx context.Context
	st  iqkvs.Store
}

func (t directTx) Get(key string) ([]byte, bool, error) { return t.st.Get(t.ctx, key) }

func (t directTx) Set(key string, value []byte, _ iqkvs.WriteOptions) error {
	return t.st.Set(t.ctx, key, value)
}

func (t directTx) Delete(key string) error { return t.st.Delete(t.ctx, key) }

// txnReadsTheStore reads the store as it was before the transaction began,
// rather than the transaction's own writes.
type txnReadsTheStore struct{ broken }

func (s txnReadsTheStore) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	before := s.Dump()
	return s.Model.Txn(ctx, func(tx iqkvs.Tx) error { return fn(staleTx{Tx: tx, before: before}) })
}

type staleTx struct {
	iqkvs.Tx
	before map[string]string
}

func (t staleTx) Get(key string) ([]byte, bool, error) {
	v, ok := t.before[key]
	if !ok {
		return nil, false, nil
	}
	return []byte(v), true, nil
}

// txnDropsDeletes ignores a delete made inside a transaction.
type txnDropsDeletes struct{ broken }

func (s txnDropsDeletes) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	return s.Model.Txn(ctx, func(tx iqkvs.Tx) error { return fn(noDeleteTx{tx}) })
}

type noDeleteTx struct{ iqkvs.Tx }

func (noDeleteTx) Delete(string) error { return nil }

// imageWritesNothing reports an image saved and writes nothing.
type imageWritesNothing struct{ broken }

func (imageWritesNothing) SaveImage(ctx context.Context, _ io.Writer) error { return ctx.Err() }

// imageNotLoaded reports every image loaded and loads none, a corrupt one
// included.
type imageNotLoaded struct{ broken }

func (imageNotLoaded) LoadImage(ctx context.Context, _ io.Reader) error { return ctx.Err() }

// imageClearsFirst clears the store before it reads the image, so that an
// image it then refuses leaves the store empty.
type imageClearsFirst struct{ broken }

func (s imageClearsFirst) LoadImage(ctx context.Context, r io.Reader) error {
	if err := s.Clear(ctx); err != nil {
		return err
	}
	return s.Model.LoadImage(ctx, r)
}

// prefixAsAString deletes by the prefix without its separator, so that "p/"
// also takes "pp".
type prefixAsAString struct{ broken }

func (s prefixAsAString) DeletePrefix(ctx context.Context, prefix string) error {
	return s.Model.DeletePrefix(ctx, strings.TrimSuffix(prefix, "/"))
}

func (s prefixAsAString) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	return s.Model.LenPrefix(ctx, strings.TrimSuffix(prefix, "/"))
}

// prefixOfNothingFails reports a prefix that no key has as an error.
type prefixOfNothingFails struct{ broken }

func (s prefixOfNothingFails) DeletePrefix(ctx context.Context, prefix string) error {
	n, err := s.Model.LenPrefix(ctx, prefix)
	if err == nil && n == 0 {
		return iqkvs.ErrNotFound
	}
	return s.Model.DeletePrefix(ctx, prefix)
}

func (s prefixOfNothingFails) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	n, err := s.Model.LenPrefix(ctx, prefix)
	if err == nil && n == 0 {
		return 0, iqkvs.ErrNotFound
	}
	return n, err
}

// lenPrefixStale counts a prefix once and gives that count from then on,
// the way a store answering from a cache it never invalidates does.
type lenPrefixStale struct {
	broken
	counted map[string]int64
}

func (s lenPrefixStale) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	if n, ok := s.counted[prefix]; ok {
		return n, nil
	}
	n, err := s.Model.LenPrefix(ctx, prefix)
	if err == nil {
		s.counted[prefix] = n
	}
	return n, err
}

// lenPrefixUnknown claims no exact count and answers every prefix count with
// -1, which [iqkvs.PrefixCounter] says is the answer when the count is
// unknown. It is not broken, and the suite must pass it.
type lenPrefixUnknown struct{ broken }

func (s lenPrefixUnknown) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Capabilities &^= iqkvs.CapExactLen
	delete(d.Support, iqkvs.CapExactLen)
	return d
}

func (lenPrefixUnknown) LenPrefix(context.Context, string) (int64, error) { return -1, nil }

// lenPrefixNegative claims no exact count and answers a prefix count with -2,
// which is neither a count nor the -1 [iqkvs.PrefixCounter] says an unknown
// count is.
type lenPrefixNegative struct{ lenPrefixUnknown }

func (lenPrefixNegative) LenPrefix(context.Context, string) (int64, error) { return -2, nil }

// A store that does not claim exact counts may answer a prefix count with the
// -1 [iqkvs.PrefixCounter] documents for a count it does not know, as it may
// answer Len with the -1 [iqkvs.Sizer] documents. The suite once failed such a
// store as giving something that is not a count.
func TestTheSuitePassesAStoreThatDoesNotKnowAPrefixCount(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(testing.TB) iqkvs.Store {
		return lenPrefixUnknown{broken{kvtest.NewModel(clock)}}
	}, kvtest.WithClock(clock))
}

// deletePrefixFails refuses every prefix delete.
type deletePrefixFails struct{ broken }

func (deletePrefixFails) DeletePrefix(context.Context, string) error { return errWriteRefused }

// flushFails refuses every flush.
type flushFails struct{ broken }

func (flushFails) Flush(context.Context) error { return errWriteRefused }

// flushCloses flushes by closing the store, which leaves nothing to write to
// and nothing to flush again.
type flushCloses struct{ broken }

func (s flushCloses) Flush(ctx context.Context) error {
	if err := s.Model.Flush(ctx); err != nil {
		return err
	}
	return s.Close()
}

// defaultExpiryShort gives a write naming no expiry thirteen minutes, where
// the run declares an hour.
type defaultExpiryShort struct{ broken }

func (s defaultExpiryShort) Set(ctx context.Context, key string, value []byte) error {
	return s.SetTTL(ctx, key, value, 13*time.Minute)
}

// batchLimit publishes a limit of eight operations to a batch and leaves every
// batch operation to the model, which carries out a batch over the limit
// whole. The suite accepts that of a SetMany and a GetMany, as though the store
// had split them, but an indivisible batch over the limit must be refused, so
// its BatchLimit case fails batchLimit's AtomicSetMany, which batchLimitNotKept
// inherits. The two stores built on it get the limit wrong as well in the
// operations they override.
type batchLimit struct{ broken }

const teethBatchLimit = 8

func (s batchLimit) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Limits.MaxBatchOps = teethBatchLimit
	return d
}

// batchLimitNotKept publishes a batch limit and carries out part of a SetMany
// or a GetMany over it, reporting success: a SetMany's items past the limit are
// dropped, and a GetMany answers only as many keys as the limit. Its
// indivisible batches and its batch deletes are the model's, carried out whole.
type batchLimitNotKept struct{ batchLimit }

func (s batchLimitNotKept) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.Model.SetMany(ctx, items[:min(len(items), teethBatchLimit)])
}

func (s batchLimitNotKept) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return s.Model.GetMany(ctx, keys[:min(len(keys), teethBatchLimit)], dst)
}

// batchLimitWrongError refuses a SetMany, a GetMany or an AtomicSetMany over
// its limit with an error of its own rather than as too large, and a SetMany of
// exactly the limit as well. Its batch deletes are the model's, carried out
// whole.
type batchLimitWrongError struct{ batchLimit }

func (s batchLimitWrongError) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if len(items) >= teethBatchLimit {
		return errWriteRefused
	}
	return s.Model.SetMany(ctx, items)
}

func (s batchLimitWrongError) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if len(keys) > teethBatchLimit {
		return dst, errReadRefused
	}
	return s.Model.GetMany(ctx, keys, dst)
}

func (s batchLimitWrongError) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if len(items) > teethBatchLimit {
		return errWriteRefused
	}
	return s.Model.AtomicSetMany(ctx, items)
}

// scanIsLive reads each entry of an enumeration at the moment it yields it
// rather than at the moment the enumeration began, while its descriptor says
// an enumeration observes one point in time.
type scanIsLive struct{ broken }

func (s scanIsLive) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		after := ""
		for first := true; ; first = false {
			step := iqkvs.ScanOptions{Start: after, Limit: 1, Values: o.Values}
			if !first {
				step.Start = after + "\x00"
			}
			var next *iqkvs.ScanEntry
			for e, err := range s.Model.Scan(ctx, step) {
				if err != nil {
					yield(iqkvs.ScanEntry{}, err)
					return
				}
				next = &e
			}
			if next == nil {
				return
			}
			after = next.Key
			if !yield(*next, nil) {
				return
			}
		}
	}
}

// watchFails ends every subscription with an error before it delivers
// anything.
type watchFails struct{ broken }

var errWatchRefused = errors.New("teeth: the backend refused the subscription")

func (watchFails) Watch(context.Context, iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, errWatchRefused) }
}

// watchFailsAtTheFirstChange delivers the suite's subscription probes and then
// ends the subscription with an error at the first change to any other key,
// the way a subscription that fails on its first real event does.
type watchFailsAtTheFirstChange struct{ broken }

func (s watchFailsAtTheFirstChange) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	inner := s.Model.Watch(ctx, o)
	return func(yield func(iqkvs.Event, error) bool) {
		for e, err := range inner {
			if err == nil && !strings.Contains(e.Key, "probe") {
				yield(iqkvs.Event{}, errWatchRefused)
				return
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

// watchEndsAtTheFirstChange delivers the suite's subscription probes and then
// ends the subscription without an error at the first change to any other key,
// the way a subscription whose stream the server closed on its first real event
// does when the driver takes the close for the end of the feed.
//
// It is the other half of [watchFailsAtTheFirstChange]. A case that took the
// end of a subscription for an event read the zero event, a put of the empty
// key carrying nothing: over this store every time, and over that one whenever
// the case reached its wait after the subscription had already failed.
type watchEndsAtTheFirstChange struct{ broken }

func (s watchEndsAtTheFirstChange) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	inner := s.Model.Watch(ctx, o)
	return func(yield func(iqkvs.Event, error) bool) {
		for e, err := range inner {
			if err == nil && !strings.Contains(e.Key, "probe") {
				return
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

// watchCallsEverythingADelete announces every change as a deletion.
type watchCallsEverythingADelete struct{ broken }

func (s watchCallsEverythingADelete) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	inner := s.Model.Watch(ctx, o)
	return func(yield func(iqkvs.Event, error) bool) {
		for e, err := range inner {
			if err == nil && e.Type == iqkvs.EventPut {
				e.Type = iqkvs.EventDelete
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

// watchIgnoresThePrefix delivers every change whatever prefix the
// subscription asked for, once the subscription has proved itself live.
type watchIgnoresThePrefix struct{ broken }

func (s watchIgnoresThePrefix) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	prefix := o.Prefix
	o.Prefix = ""
	inner := s.Model.Watch(ctx, o)
	return func(yield func(iqkvs.Event, error) bool) {
		for e, err := range inner {
			// The probe is the only key the suite writes under the prefix
			// before it looks, and a probe the filter let through proves only
			// what it was written to prove.
			if err == nil && strings.Contains(e.Key, "probe") && !strings.HasPrefix(e.Key, prefix) {
				continue
			}
			if !yield(e, err) {
				return
			}
		}
	}
}

// Assert at compile time that the transactions above are transactions.
var (
	_ iqkvs.Tx = directTx{}
	_ iqkvs.Tx = staleTx{}
	_ iqkvs.Tx = noDeleteTx{}
)

// errWriteRefused and errReadRefused stand for a backend that refused a write
// or a read. writesFail and readsFail refuse with them, and so do several other
// broken stores in these tests. Neither wraps anything the suite recognises, so
// a case that reports one has reported the store's own error.
var (
	errWriteRefused = errors.New("teeth: the backend refused the write")
	errReadRefused  = errors.New("teeth: the backend refused the read")
)

// writesFail refuses every write through the store's interfaces with an
// error of its own, the way a store pointed at a read-only replica does, and
// reads as the model does.
type writesFail struct{ broken }

func (writesFail) Set(context.Context, string, []byte) error { return errWriteRefused }

func (writesFail) SetString(context.Context, string, string) error { return errWriteRefused }

func (writesFail) SetTTL(context.Context, string, []byte, time.Duration) error {
	return errWriteRefused
}

func (writesFail) Delete(context.Context, string) error { return errWriteRefused }

func (writesFail) Create(context.Context, string, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) Replace(context.Context, string, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) CompareAndSwap(context.Context, string, iqkvs.Version, []byte, iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	return false, iqkvs.Version{}, errWriteRefused
}

func (writesFail) CompareAndDelete(context.Context, string, iqkvs.Version) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) CompareAndSwapValue(context.Context, string, []byte, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) Swap(context.Context, string, []byte, iqkvs.WriteOptions) ([]byte, bool, error) {
	return nil, false, errWriteRefused
}

func (writesFail) Touch(context.Context, string, time.Duration) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) Persist(context.Context, string) (bool, error) { return false, errWriteRefused }

func (writesFail) GetAndTouch(context.Context, string, time.Duration) ([]byte, bool, error) {
	return nil, false, errWriteRefused
}

func (writesFail) Increment(context.Context, string, int64, time.Duration) (int64, error) {
	return 0, errWriteRefused
}

func (writesFail) SetMany(context.Context, []iqkvs.SetItem) error       { return errWriteRefused }
func (writesFail) DeleteMany(context.Context, []string) error           { return errWriteRefused }
func (writesFail) AtomicSetMany(context.Context, []iqkvs.SetItem) error { return errWriteRefused }
func (writesFail) AtomicDeleteMany(context.Context, []string) error     { return errWriteRefused }
func (writesFail) DeletePrefix(context.Context, string) error           { return errWriteRefused }
func (writesFail) Clear(context.Context) error                          { return errWriteRefused }
func (writesFail) Flush(context.Context) error                          { return errWriteRefused }

func (writesFail) Txn(context.Context, func(iqkvs.Tx) error) error { return errWriteRefused }

func (writesFail) LoadImage(context.Context, io.Reader) error { return errWriteRefused }

// readsFail refuses with an error of its own every read through Get,
// GetString, Append, View, Exists, GetVersioned, Revision, Expiration,
// GetAndTouch, GetMany, Scan, Keys, NewIterator, Len, Bytes, LenPrefix and
// SaveImage, which are the reads of a key, of a count and of the whole
// contents that can return an error, and writes as the model does. Stats, a
// Swap's previous value, a transaction's reads and a subscription's events
// are the model's.
type readsFail struct{ broken }

func (readsFail) Get(context.Context, string) ([]byte, bool, error) {
	return nil, false, errReadRefused
}

func (readsFail) GetString(context.Context, string) (string, bool, error) {
	return "", false, errReadRefused
}

func (readsFail) Append(_ context.Context, _ string, dst []byte) ([]byte, bool, error) {
	return dst, false, errReadRefused
}

func (readsFail) GetAndTouch(context.Context, string, time.Duration) ([]byte, bool, error) {
	return nil, false, errReadRefused
}

func (readsFail) GetVersioned(context.Context, string) (iqkvs.VersionedValue, bool, error) {
	return iqkvs.VersionedValue{}, false, errReadRefused
}

func (readsFail) Revision(context.Context, string) (uint64, bool, error) {
	return 0, false, errReadRefused
}

func (readsFail) Exists(context.Context, string) (bool, error) { return false, errReadRefused }

func (readsFail) Expiration(context.Context, string) (iqkvs.ExpirationInfo, error) {
	return iqkvs.ExpirationInfo{}, errReadRefused
}

func (readsFail) View(context.Context, string, func([]byte) error) (bool, error) {
	return false, errReadRefused
}

func (readsFail) GetMany(_ context.Context, _ []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return dst, errReadRefused
}

func (readsFail) Scan(context.Context, iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return iqkvs.ScanError(errReadRefused)
}

func (readsFail) Keys(context.Context, iqkvs.ScanOptions) iter.Seq2[string, error] {
	return iqkvs.KeyScanError(errReadRefused)
}

func (readsFail) NewIterator(context.Context, iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return nil, errReadRefused
}

func (readsFail) Len(context.Context) (int64, error)               { return 0, errReadRefused }
func (readsFail) Bytes(context.Context) (int64, error)             { return 0, errReadRefused }
func (readsFail) LenPrefix(context.Context, string) (int64, error) { return 0, errReadRefused }

func (readsFail) SaveImage(context.Context, io.Writer) error { return errReadRefused }

// losesTheCause reports each error the methods below return as text that wraps
// nothing, the way a driver whose error mapping formats the cause into a
// message rather than wrapping it does. The text is the model's, so what failed
// is still readable; what a caller can no longer do is ask errors.Is.
type losesTheCause struct{ broken }

// lost is err with its chain cut.
func lost(err error) error {
	if err == nil {
		return nil
	}
	return errors.New("teeth: " + err.Error())
}

func (s losesTheCause) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, found, err := s.Model.Get(ctx, key)
	return v, found, lost(err)
}

func (s losesTheCause) Set(ctx context.Context, key string, value []byte) error {
	return lost(s.Model.Set(ctx, key, value))
}

func (s losesTheCause) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return lost(s.Model.SetTTL(ctx, key, value, ttl))
}

func (s losesTheCause) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	n, err := s.Model.Increment(ctx, key, delta, ttl)
	return n, lost(err)
}

func (s losesTheCause) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, value []byte,
	o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	ok, v, err := s.Model.CompareAndSwap(ctx, key, expected, value, o)
	return ok, v, lost(err)
}

func (s losesTheCause) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	ok, err := s.Model.Create(ctx, key, value, o)
	return ok, lost(err)
}

func (s losesTheCause) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	ok, err := s.Model.Replace(ctx, key, value, o)
	return ok, lost(err)
}

func (s losesTheCause) CompareAndSwapValue(ctx context.Context, key string, old, value []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	ok, err := s.Model.CompareAndSwapValue(ctx, key, old, value, o)
	return ok, lost(err)
}

func (s losesTheCause) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	prev, found, err := s.Model.Swap(ctx, key, value, o)
	return prev, found, lost(err)
}

func (s losesTheCause) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return lost(s.Model.SetMany(ctx, items))
}

func (s losesTheCause) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	ok, err := s.Model.Touch(ctx, key, ttl)
	return ok, lost(err)
}

func (s losesTheCause) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	v, found, err := s.Model.GetAndTouch(ctx, key, ttl)
	return v, found, lost(err)
}

func (s losesTheCause) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	inner := s.Model.Keys(ctx, o)
	return func(yield func(string, error) bool) {
		for k, err := range inner {
			if !yield(k, lost(err)) {
				return
			}
		}
	}
}

func (s losesTheCause) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	inner := s.Model.Scan(ctx, o)
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for e, err := range inner {
			if !yield(e, lost(err)) {
				return
			}
		}
	}
}

func (s losesTheCause) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	it, err := s.Model.NewIterator(ctx, o)
	return it, lost(err)
}

func (s losesTheCause) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	found, err := s.Model.View(ctx, key, fn)
	return found, lost(err)
}

func (s losesTheCause) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	return lost(s.Model.Txn(ctx, fn))
}

// phantomHit reports a key nobody wrote as found, with nothing in it.
type phantomHit struct{ broken }

func (s phantomHit) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, _, err := s.Model.Get(ctx, key)
	return v, err == nil, err
}

// dropsWrites acknowledges every Set and keeps none of them.
type dropsWrites struct{ broken }

func (dropsWrites) Set(ctx context.Context, _ string, _ []byte) error { return ctx.Err() }

// keepsTheFirst keeps the first value Set to a key and acknowledges every
// later Set to it without making it, the way a store that sets with a
// create-only primitive does. Its other writes are the model's.
type keepsTheFirst struct{ broken }

func (s keepsTheFirst) Set(ctx context.Context, key string, value []byte) error {
	_, err := s.Create(ctx, key, value, iqkvs.WriteOptions{})
	return err
}

// emptyIsDeleted drops a value of no bytes, the way a store that cannot hold
// one and treats it as a delete does.
type emptyIsDeleted struct{ broken }

func (s emptyIsDeleted) Set(ctx context.Context, key string, value []byte) error {
	if len(value) == 0 {
		return s.Delete(ctx, key)
	}
	return s.Model.Set(ctx, key, value)
}

// emptyIsMarked stores a value of no bytes as a single marker byte and does not
// take the marker off when it reads it back, the way a store whose backend
// cannot hold an empty value and pads it does when its read path forgets.
type emptyIsMarked struct{ broken }

func (s emptyIsMarked) Set(ctx context.Context, key string, value []byte) error {
	if len(value) == 0 {
		value = []byte{0}
	}
	return s.Model.Set(ctx, key, value)
}

// deleteOfAbsentFails reports deleting a key that is not there as an error.
type deleteOfAbsentFails struct{ broken }

func (s deleteOfAbsentFails) Delete(ctx context.Context, key string) error {
	found, err := s.Exists(ctx, key)
	if err != nil {
		return err
	}
	if !found {
		return iqkvs.ErrNotFound
	}
	return s.Model.Delete(ctx, key)
}

// foldsSeparators stores a key with every slash turned into a colon, so that
// two keys differing only in their separator are one key.
type foldsSeparators struct{ broken }

func fold(key string) string { return strings.ReplaceAll(key, "/", ":") }

func (s foldsSeparators) Set(ctx context.Context, key string, value []byte) error {
	return s.Model.Set(ctx, fold(key), value)
}

func (s foldsSeparators) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.Model.Get(ctx, fold(key))
}

// truncatesValues publishes a value limit of eight kibibytes and keeps only the
// first four kibibytes of a value written with Set, the way a store whose
// backend has a smaller limit than the one it publishes does.
type truncatesValues struct{ broken }

func (s truncatesValues) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Limits.MaxValueBytes = 8 << 10
	return d
}

func (s truncatesValues) Set(ctx context.Context, key string, value []byte) error {
	if len(value) > 4<<10 {
		value = value[:4<<10]
	}
	return s.Model.Set(ctx, key, value)
}

// writesWhenCancelled makes a write whose context was cancelled before it began,
// and then reports the cancellation.
type writesWhenCancelled struct{ broken }

func (s writesWhenCancelled) Set(ctx context.Context, key string, value []byte) error {
	if err := s.Model.Set(context.WithoutCancel(ctx), key, value); err != nil {
		return err
	}
	return ctx.Err()
}

// keepsTheCallersSlice keeps the slice a caller wrote rather than a copy, so
// that the caller's next use of its buffer changes what is stored.
type keepsTheCallersSlice struct {
	broken
	kept map[string][]byte
}

func (s keepsTheCallersSlice) Set(ctx context.Context, key string, value []byte) error {
	if err := s.Model.Set(ctx, key, value); err != nil {
		return err
	}
	s.kept[key] = value
	return nil
}

func (s keepsTheCallersSlice) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if v, ok := s.kept[key]; ok {
		return bytes.Clone(v), true, nil
	}
	return s.Model.Get(ctx, key)
}

// handsOutItsOwnSlice returns the slice it holds rather than a copy, so that a
// caller changing what it was given changes what is stored.
type handsOutItsOwnSlice struct {
	broken
	held map[string][]byte
}

func (s handsOutItsOwnSlice) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if v, ok := s.held[key]; ok {
		return v, true, nil
	}
	v, found, err := s.Model.Get(ctx, key)
	if found {
		s.held[key] = v
	}
	return v, found, err
}

// closeFails fails every Close.
type closeFails struct{ broken }

func (s closeFails) Close() error {
	_ = s.Model.Close()
	return errors.New("teeth: the connection could not be released")
}

// secondCloseFails closes once and fails every Close after that, the way a
// store that closes a connection pool without checking whether it already has
// does.
type secondCloseFails struct {
	broken
	closes *atomic.Int32
}

func (s secondCloseFails) Close() error {
	if s.closes.Add(1) > 1 {
		return errors.New("teeth: the pool is already closed")
	}
	return s.Model.Close()
}

// servesAfterClose reports Close as done and goes on serving.
type servesAfterClose struct{ broken }

func (servesAfterClose) Close() error { return nil }

// coreOnly publishes the model's descriptor and has, beyond Descriptor and
// Close, only the portable core's methods, so that everything the descriptor
// advertises beyond them is a promise with no method behind it.
type coreOnly struct{ m *kvtest.Model }

func (s coreOnly) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.m.Get(ctx, key)
}

func (s coreOnly) Set(ctx context.Context, key string, value []byte) error {
	return s.m.Set(ctx, key, value)
}

func (s coreOnly) Delete(ctx context.Context, key string) error { return s.m.Delete(ctx, key) }
func (s coreOnly) Descriptor() iqkvs.Descriptor                 { return s.m.Descriptor() }
func (s coreOnly) Close() error                                 { return s.m.Close() }

// swapUndeclared implements Swap, as the model does, and leaves it out of the
// descriptor.
type swapUndeclared struct{ broken }

func (s swapUndeclared) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Capabilities &^= iqkvs.CapSwap
	delete(d.Support, iqkvs.CapSwap)
	return d
}

// boundMode is how a bounded store below keeps, or fails to keep, its bound.
type boundMode int

const (
	// boundIgnored publishes the bound and admits everything.
	boundIgnored boundMode = iota
	// boundOnSetOnly refuses a Set past the bound as a capacity error and
	// admits a new entry through every other door.
	boundOnSetOnly
	// boundWrongError refuses a Set past the bound with an error of its own.
	boundWrongError
	// boundOneShort refuses a Set once it holds one entry fewer than its bound.
	boundOneShort
	// boundByEvicting makes room for a Set past the bound by discarding the
	// oldest entry it was given, and its descriptor says it does not evict.
	boundByEvicting
	// boundCountsOverwrites refuses a Set once it is full even when the Set
	// overwrites an entry it holds, which creates nothing.
	boundCountsOverwrites
	// boundNeverFreesAPlace counts the entries it has admitted and never
	// counts a delete, so a place freed is never given out again.
	boundNeverFreesAPlace
	// boundEvictsAndRefuses says it may evict and refuses a Set past the bound
	// as a capacity error instead.
	boundEvictsAndRefuses
)

// bounded is the model publishing an entry bound and keeping it on Set as mode
// says. A Set decides from the model's count and then writes, holding a lock
// across both so that Sets racing each other are admitted one at a time;
// every other door is the model's own.
type bounded struct {
	broken
	max  int64
	mode boundMode
	sets *boundedSets
}

// boundedSets is what a bounded store's Sets share: the lock they hold, the
// keys they admitted in the order they arrived, which a store that evicts
// evicts from, and how many they admitted, which a store that never frees a
// place counts by.
type boundedSets struct {
	mu       sync.Mutex
	order    []string
	admitted int64
}

func newBounded(m *kvtest.Model, maxEntries int64, mode boundMode) bounded {
	return bounded{broken: broken{m}, max: maxEntries, mode: mode, sets: &boundedSets{}}
}

// mayEvict is the model saying it may discard entries on its own. The suite
// reads what a store may do from the plain store's descriptor, so a bounded
// store saying it may evict needs the plain one to say so too.
type mayEvict struct{ broken }

func (s mayEvict) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Retention = iqkvs.MayEvict
	return d
}

func (s bounded) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Limits.MaxEntries = s.max
	if s.mode == boundEvictsAndRefuses {
		d.Retention = iqkvs.MayEvict
	}
	return d
}

func (s bounded) Set(ctx context.Context, key string, value []byte) error {
	if s.mode == boundIgnored {
		return s.Model.Set(ctx, key, value)
	}
	s.sets.mu.Lock()
	defer s.sets.mu.Unlock()
	exists, err := s.Exists(ctx, key)
	if err != nil {
		return err
	}
	held, err := s.Len(ctx)
	if err != nil {
		return err
	}
	if s.mode == boundNeverFreesAPlace {
		held = s.sets.admitted
	}
	room := s.max
	if s.mode == boundOneShort {
		room--
	}
	if held >= room && (!exists || s.mode == boundCountsOverwrites) {
		switch s.mode {
		case boundWrongError:
			return errWriteRefused
		case boundByEvicting:
			if len(s.sets.order) > 0 {
				oldest := s.sets.order[0]
				s.sets.order = s.sets.order[1:]
				if err := s.Delete(ctx, oldest); err != nil {
					return err
				}
			}
		default:
			return iqkvs.ErrCapacity
		}
	}
	if !exists {
		s.sets.order = append(s.sets.order, key)
		s.sets.admitted++
	}
	return s.Model.Set(ctx, key, value)
}

// overwritesFail refuses a Set or SetTTL to a key that is already there, the
// way a store writing with a create-only primitive and reporting its conflict
// does. Its other writes are the model's.
type overwritesFail struct{ broken }

func (s overwritesFail) Set(ctx context.Context, key string, value []byte) error {
	created, err := s.Create(ctx, key, value, iqkvs.WriteOptions{})
	if err == nil && !created {
		return errWriteRefused
	}
	return err
}

func (s overwritesFail) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return err
	}
	created, err := s.Create(ctx, key, value, iqkvs.WriteOptions{TTL: ttl})
	if err == nil && !created {
		return errWriteRefused
	}
	return err
}

// deletesFail refuses every Delete of a key that is there. Its other deletes
// are the model's.
type deletesFail struct{ broken }

func (s deletesFail) Delete(ctx context.Context, key string) error {
	found, err := s.Exists(ctx, key)
	if err != nil || !found {
		return err
	}
	return errWriteRefused
}

// The slow-subscriber case is the one check in the suite that judges a store
// by how long its writes take, and a check about time can be wrong in both
// directions. A fixed bound can reject a slow writer even when no subscriber
// delays it. The bound is held both ways here, by the mechanism [TestTheSuiteFailsABrokenStore] uses
// and in a child of its own: the check must fail a store whose writer waits
// for a subscriber that has stopped reading until the subscriber reads again,
// and one whose writer waits the same way but only on a write that changes
// its key's value, and it must pass a store whose every Set takes six
// milliseconds, which is a thousand writes in over six seconds with nobody
// waiting for anybody. The fixed bound failed that store.
//
// The check gives every goroutine's stack before it fails, so that a stall in
// CI says where the writer waited, and the two stores it fails are held to
// that too: the child's output has to show the case's writes waiting in the
// store's Set. They are the only children that reach the timeout, so the
// stacks cost this test nothing it was not already spending.
//
// The child runs that one case, in one era, once. Every other check would
// take six milliseconds a Set over the slow store, and the case is what is
// under test.
func TestTheSlowSubscriberCheckTellsABlockedWriterFromASlowOne(t *testing.T) {
	if os.Getenv(watchTeethEnv) != "" {
		t.Skip("running as the child")
	}
	const subtest = "TestWatchTeethChild/AfterTheEpoch/Watch/SlowSubscriberNeverBlocksAWriter"
	args := append(teethChildArgs(os.Args[1:]),
		// Later than the selection teethChildArgs gives, so these are the ones
		// the flag package keeps.
		"-test.run=^TestWatchTeethChild$/^AfterTheEpoch$/^Watch$/^SlowSubscriberNeverBlocksAWriter$",
		"-test.count=1", "-test.v=true")

	for _, c := range []struct {
		name  string
		store string
		pass  bool
		want  string
	}{
		{
			name: "WriterWaitsForTheSubscriber", store: "a writer waits for a subscriber that stopped reading until it reads again",
			want: "writes stalled behind a subscriber that stopped reading",
		},
		{
			name: "WriterWaitsOnlyForAChange", store: "a writer that changes a value waits for a subscriber that stopped reading",
			want: "writes stalled behind a subscriber that stopped reading",
		},
		{
			name: "EveryWriteIsSlow", store: "every Set takes six milliseconds and none waits for a subscriber",
			pass: true, want: "--- PASS: " + subtest + " ",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.CommandContext(testutil.CleanupContext(t), os.Args[0], args...)
			cmd.Env = append(os.Environ(), watchTeethEnv+"="+c.name)
			out, err := cmd.CombinedOutput()
			switch {
			case c.pass && err != nil:
				t.Fatalf("the check failed a store in which %s:\n%s", c.store, tail(string(out), 30))
			case !c.pass && err == nil:
				t.Fatalf("the check passed a store in which %s:\n%s", c.store, tail(string(out), 30))
			}
			if !strings.Contains(string(out), c.want) {
				t.Errorf("the child's output for a store in which %s does not say %q:\n%s",
					c.store, c.want, tail(string(out), 30))
			}
			if c.pass {
				return
			}
			for _, frame := range stalledWriterFrames {
				if !strings.Contains(string(out), frame) {
					t.Errorf("the child's output for a store in which %s has no %q, so it does not show where the writer waited:\n%s",
						c.store, frame, tail(string(out), 30))
				}
			}
		})
	}
}

// TestWatchTeethChild is the child: the suite over one of the stores above.
func TestWatchTeethChild(t *testing.T) {
	name := os.Getenv(watchTeethEnv)
	if name == "" {
		t.Skip("run by TestTheSlowSubscriberCheckTellsABlockedWriterFromASlowOne")
	}
	var build func(*kvtest.Model) iqkvs.Store
	switch name {
	case "WriterWaitsForTheSubscriber":
		build = func(m *kvtest.Model) iqkvs.Store {
			return writerWaits{broken: broken{m}, mu: &sync.Mutex{}, subs: map[*waitingSub]struct{}{}}
		}
	case "WriterWaitsOnlyForAChange":
		build = func(m *kvtest.Model) iqkvs.Store {
			return changeWaits{writerWaits{broken: broken{m}, mu: &sync.Mutex{}, subs: map[*waitingSub]struct{}{}}}
		}
	case "EveryWriteIsSlow":
		build = func(m *kvtest.Model) iqkvs.Store { return everyWriteSlow{broken{m}} }
	default:
		t.Fatalf("no store here is called %q", name)
	}
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(testing.TB) iqkvs.Store {
		return build(kvtest.NewModel(clock))
	}, kvtest.WithClock(clock))
}

const watchTeethEnv = "IQKVS_KVTEST_WATCH_TEETH"

// stalledWriterFrames is what the stacks a failing child logs have to hold: the
// heading the check gives them, the case's writes, and the store's Set they
// wait in, which both stores that wait for a subscriber reach.
var stalledWriterFrames = []string{
	"every goroutine's stack",
	"github.com/iqhive/iqkvs/kvtest.stallWrites(",
	"github.com/iqhive/iqkvs/kvtest_test.writerWaits.Set(",
}

// writerWaits is a store whose writer waits for its subscribers, the way one
// whose fan-out is a blocking send to each subscriber does.
//
// Every Set hands each open subscription a token once the write is made, and
// a subscription takes its tokens back only when its subscriber asks for the
// next event. A subscriber that stops asking leaves them there, and once as
// many are waiting as the subscription's buffer holds, the next Set waits with
// them until the writer's context ends.
type writerWaits struct {
	broken
	mu   *sync.Mutex
	subs map[*waitingSub]struct{}
}

// waitingSub is one subscription's tokens, counted under a mutex up to size;
// taken says that tokens were taken back, and gone is closed when the
// subscription ends so that a Set waiting on it stops.
type waitingSub struct {
	mu     sync.Mutex
	size   int
	tokens int
	taken  chan struct{}
	gone   chan struct{}
}

// give hands the subscription a token, waiting while it holds as many as its
// buffer, until it ends or ctx does.
func (sub *waitingSub) give(ctx context.Context) error {
	for {
		sub.mu.Lock()
		if sub.tokens < sub.size {
			sub.tokens++
			room := sub.tokens < sub.size
			sub.mu.Unlock()
			if room {
				// Another Set may be waiting for the room this one left.
				sub.nudge()
			}
			return nil
		}
		sub.mu.Unlock()
		select {
		case <-sub.taken:
		case <-sub.gone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// takeAll takes every token back.
func (sub *waitingSub) takeAll() {
	sub.mu.Lock()
	sub.tokens = 0
	sub.mu.Unlock()
	sub.nudge()
}

func (sub *waitingSub) nudge() {
	select {
	case sub.taken <- struct{}{}:
	default:
	}
}

func (s writerWaits) Set(ctx context.Context, key string, value []byte) error {
	if err := s.Model.Set(ctx, key, value); err != nil {
		return err
	}
	s.mu.Lock()
	subs := make([]*waitingSub, 0, len(s.subs))
	for sub := range s.subs {
		subs = append(subs, sub)
	}
	s.mu.Unlock()
	for _, sub := range subs {
		if err := sub.give(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (s writerWaits) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	inner := s.Model.Watch(ctx, o)
	size := o.Buffer
	if size <= 0 {
		size = iqkvs.DefaultWatchBuffer
	}
	return func(yield func(iqkvs.Event, error) bool) {
		sub := &waitingSub{size: size, taken: make(chan struct{}, 1), gone: make(chan struct{})}
		s.mu.Lock()
		s.subs[sub] = struct{}{}
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			delete(s.subs, sub)
			s.mu.Unlock()
			close(sub.gone)
		}()

		for e, err := range inner {
			// The subscriber is asking for the next event, so it has taken
			// everything written before it asked.
			sub.takeAll()
			if !yield(e, err) {
				return
			}
		}
	}
}

type changeWaits struct{ writerWaits }

func (s changeWaits) Set(ctx context.Context, key string, value []byte) error {
	old, found, err := s.Get(ctx, key)
	if err != nil {
		return err
	}
	if found && bytes.Equal(old, value) {
		return s.Model.Set(ctx, key, value)
	}
	return s.writerWaits.Set(ctx, key, value)
}

// everyWriteSlow is a store whose every Set takes six milliseconds, whether
// anybody is subscribed or not. Its other writes are the model's, which is
// enough here: Set is the only write the slow-subscriber case makes.
type everyWriteSlow struct{ broken }

func (s everyWriteSlow) Set(ctx context.Context, key string, value []byte) error {
	if ctx == nil {
		return s.Model.Set(ctx, key, value)
	}
	timer := time.NewTimer(6 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.Model.Set(ctx, key, value)
}
