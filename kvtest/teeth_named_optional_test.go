package kvtest_test

import (
	"context"
	"errors"
	"io"
	"iter"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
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
