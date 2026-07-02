package dynamodb

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"iter"
	"maps"
	"strconv"
	"time"
)

// get reads one item.
func (s *Store) get(ctx context.Context, op iqkvs.Operation, key, projection string) (record, error) {
	in := &ddb.GetItemInput{
		TableName:      aws.String(s.cfg.Table),
		Key:            keyOf(key),
		ConsistentRead: aws.Bool(s.cfg.ConsistentRead),
	}
	if projection != "" {
		in.ProjectionExpression = aws.String(projection)
		in.ExpressionAttributeNames = exprNames(projection)
	}
	out, err := s.client.GetItem(ctx, in)
	if err != nil {
		return record{}, s.wrap(op, err, false)
	}
	return decode(out.Item, s.now()), nil
}

// Get returns the key's value, or a miss for an item that has lapsed.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	r, err := s.get(ctx, iqkvs.OpGet, key, "")
	return r.value, r.found, err
}

// Exists reads the key and its expiry and not its value.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpExists, key); err != nil {
		return false, err
	}
	r, err := s.get(ctx, iqkvs.OpExists, key, "#k, #exp")
	return r.found, err
}

func (s *Store) guard(ctx context.Context, op iqkvs.Operation, key string) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateKey(op, key)
}

func (s *Store) guardWrite(ctx context.Context, op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateWrite(op, key, value, ttl)
}

// Set stores value with no expiry.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.guardWrite(ctx, iqkvs.OpSet, key, value, 0); err != nil {
		return err
	}
	_, err := s.put(ctx, iqkvs.OpSet, key, value, 0, false, false)
	return err
}

// SetTTL stores value to lapse after ttl.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := s.guardWrite(ctx, iqkvs.OpSet, key, value, ttl); err != nil {
		return err
	}
	if ttl == 0 {
		return driverutil.Invalid(iqkvs.OpSet, driverName, fmt.Errorf("%w: dynamodb: the expiry is zero", iqkvs.ErrInvalidTTL))
	}
	_, err := s.put(ctx, iqkvs.OpSet, key, value, ttl, false, false)
	return err
}

// put writes value whatever the key holds: one UpdateItem that carries the
// key's life on if it is live or absent, and, if it has lapsed, a second that
// begins a new one. preserve keeps a live key's expiry. It returns the item as
// it was, for Swap.
func (s *Store) put(ctx context.Context, op iqkvs.Operation, key string, value []byte, ttl time.Duration, old, preserve bool) (record, error) {
	for range s.cfg.CASAttempts {
		now := s.now()
		w := valueWrite{value: value, keepExpiry: preserve && ttl == 0}
		if ttl > 0 {
			w.exp = expiryAt(now, ttl)
		}
		out, err := s.client.UpdateItem(ctx, s.updateInput(key, w, condAbsentOrLive, nil, now, old))
		if err == nil {
			return decode(out.Attributes, now), nil
		}
		if !conditionFailed(err) {
			return record{}, s.wrap(op, err, true)
		}
		// The item is there and has lapsed: a new life, on the condition
		// that it is still lapsed.
		w.fresh, w.keepExpiry = true, false
		_, err = s.client.UpdateItem(ctx, s.updateInput(key, w, condLapsed, nil, now, old))
		if err == nil {
			return record{}, nil
		}
		if !conditionFailed(err) {
			return record{}, s.wrap(op, err, true)
		}
	}
	return record{}, s.conflict(op)
}

// Delete removes the key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete, key); err != nil {
		return err
	}
	_, err := s.client.DeleteItem(ctx, &ddb.DeleteItemInput{TableName: aws.String(s.cfg.Table), Key: keyOf(key)})
	if err != nil {
		return s.wrap(iqkvs.OpDelete, err, true)
	}
	return nil
}

// writeFor is the write a conditional operation makes: its value, and the
// expiry the options ask for.
func (s *Store) writeFor(value []byte, o iqkvs.WriteOptions, now time.Time) valueWrite {
	w := valueWrite{value: value, keepExpiry: o.PreserveTTL}
	if o.TTL > 0 {
		w.exp, w.keepExpiry = expiryAt(now, o.TTL), false
	}
	return w
}

// conditional runs one UpdateItem and reports whether its condition held.
func (s *Store) conditional(ctx context.Context, op iqkvs.Operation, in *ddb.UpdateItemInput) (record, bool, error) {
	out, err := s.client.UpdateItem(ctx, in)
	if conditionFailed(err) {
		return record{}, false, nil
	}
	if err != nil {
		return record{}, false, s.wrap(op, err, true)
	}
	return decode(out.Attributes, s.now()), true, nil
}

// Create stores value only if the key is absent or has lapsed, beginning a
// new life.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCreate, key, value, o.TTL); err != nil {
		return false, err
	}
	now := s.now()
	w := s.writeFor(value, o, now)
	w.fresh, w.keepExpiry = true, false
	_, ok, err := s.conditional(ctx, iqkvs.OpCreate, s.updateInput(key, w, condAbsentOrLapsed, nil, now, false))
	return ok, err
}

// Replace stores value only if the key is live.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpReplace, key, value, o.TTL); err != nil {
		return false, err
	}
	now := s.now()
	_, ok, err := s.conditional(ctx, iqkvs.OpReplace, s.updateInput(key, s.writeFor(value, o, now), condLive, nil, now, false))
	return ok, err
}

// GetVersioned returns the value and its version: the key's life and its
// write counter.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	r, err := s.get(ctx, iqkvs.OpGet, key, "")
	if err != nil || !r.found {
		return iqkvs.VersionedValue{}, false, err
	}
	return iqkvs.VersionedValue{Value: r.value, Version: token(r)}, true, nil
}

// expected reads a version this driver produced into the values a condition
// compares with.
func expected(op iqkvs.Operation, v iqkvs.Version) (map[string]types.AttributeValue, error) {
	if v.Driver != driverName || len(v.Token) != 16 {
		return nil, driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: dynamodb: the version was produced by %q", iqkvs.ErrInvalidVersion, v.Driver),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return map[string]types.AttributeValue{
		":elife": num(binary.BigEndian.Uint64(v.Token[:8])),
		":ever":  num(binary.BigEndian.Uint64(v.Token[8:])),
	}, nil
}

const condAtVersion = "(" + condLive + ") AND #life = :elife AND #ver = :ever"

// CompareAndSwap writes replacement only if the key is at expected, or, for
// the zero version, is absent. DynamoDB makes the comparison.
func (s *Store) CompareAndSwap(ctx context.Context, key string, exp iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, iqkvs.Version{}, err
	}
	now := s.now()
	w := s.writeFor(replacement, o, now)
	var in *ddb.UpdateItemInput
	switch {
	case exp.IsZero():
		w.fresh, w.keepExpiry = true, false
		in = s.updateInput(key, w, condAbsentOrLapsed, nil, now, false)
	default:
		values, err := expected(iqkvs.OpCompareAndSwap, exp)
		if err != nil {
			return false, iqkvs.Version{}, err
		}
		in = s.updateInput(key, w, condAtVersion, values, now, false)
	}
	r, ok, err := s.conditional(ctx, iqkvs.OpCompareAndSwap, in)
	if err != nil || !ok {
		return false, iqkvs.Version{}, err
	}
	return true, token(r), nil
}

// CompareAndDelete deletes the key only if it is at expected.
func (s *Store) CompareAndDelete(ctx context.Context, key string, exp iqkvs.Version) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if exp.IsZero() {
		return false, nil
	}
	values, err := expected(iqkvs.OpCompareAndDelete, exp)
	if err != nil {
		return false, err
	}
	values[":now"] = num(s.now().Unix())
	_, err = s.client.DeleteItem(ctx, &ddb.DeleteItemInput{
		TableName:                 aws.String(s.cfg.Table),
		Key:                       keyOf(key),
		ConditionExpression:       aws.String(condAtVersion),
		ExpressionAttributeNames:  exprNames(condAtVersion),
		ExpressionAttributeValues: values,
	})
	if conditionFailed(err) {
		return false, nil
	}
	if err != nil {
		return false, s.wrap(iqkvs.OpCompareAndDelete, err, true)
	}
	return true, nil
}

// CompareAndSwapValue writes replacement only if the key holds exactly old,
// compared by DynamoDB.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o.TTL); err != nil {
		return false, err
	}
	now := s.now()
	cond := "(" + condLive + ") AND #v = :old"
	in := s.updateInput(key, s.writeFor(replacement, o, now), cond, map[string]types.AttributeValue{":old": bin(old)}, now, false)
	_, ok, err := s.conditional(ctx, iqkvs.OpCompareAndSwap, in)
	return ok, err
}

// Swap writes value and returns the one it replaced, with DynamoDB returning
// the item as it was in the same request.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpSwap, key, value, o.TTL); err != nil {
		return nil, false, err
	}
	prev, err := s.put(ctx, iqkvs.OpSwap, key, value, o.TTL, true, o.PreserveTTL)
	if err != nil || !prev.found {
		return nil, false, err
	}
	return prev.value, true, nil
}

// Increment adds delta to a decimal counter: a read, and a write conditioned
// on the life and counter the read saw, repeated when another writer got
// there first. An expiry applies only when the increment creates the key.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, driverutil.Invalid(iqkvs.OpIncrement, driverName, fmt.Errorf("%w: dynamodb: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	for range s.cfg.CASAttempts {
		r, err := s.get(ctx, iqkvs.OpIncrement, key, "")
		if err != nil {
			return 0, err
		}
		var current int64
		if r.found {
			if current, err = driverutil.ParseCounter(r.value); err != nil {
				return 0, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
					driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
			}
		}
		next, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return 0, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		now := s.now()
		var in *ddb.UpdateItemInput
		switch {
		case r.found:
			w := valueWrite{value: driverutil.FormatCounter(next), keepExpiry: true}
			in = s.updateInput(key, w, condAtVersion, map[string]types.AttributeValue{
				":elife": num(r.life), ":ever": num(r.ver),
			}, now, false)
		default:
			w := valueWrite{value: driverutil.FormatCounter(next), fresh: true}
			if ttl > 0 {
				w.exp = expiryAt(now, ttl)
			}
			in = s.updateInput(key, w, condAbsentOrLapsed, nil, now, false)
		}
		if _, ok, err := s.conditional(ctx, iqkvs.OpIncrement, in); err != nil || ok {
			return next, err
		}
	}
	return 0, s.conflict(iqkvs.OpIncrement)
}

// Touch gives a live key a new expiry.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, found, err := s.retime(ctx, iqkvs.OpTouch, key, ttl)
	return found, err
}

// GetAndTouch is Touch returning the value, from the same request.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	return s.retime(ctx, iqkvs.OpGetAndTouch, key, ttl)
}

func (s *Store) retime(ctx context.Context, op iqkvs.Operation, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := s.guard(ctx, op, key); err != nil {
		return nil, false, err
	}
	if ttl <= 0 {
		return nil, false, driverutil.Invalid(op, driverName, fmt.Errorf("%w: dynamodb: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	now := s.now()
	r, ok, err := s.conditional(ctx, op, &ddb.UpdateItemInput{
		TableName:                aws.String(s.cfg.Table),
		Key:                      keyOf(key),
		UpdateExpression:         aws.String("SET #exp = :exp"),
		ConditionExpression:      aws.String(condLive),
		ExpressionAttributeNames: exprNames("SET #exp = :exp", condLive),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":exp": num(expiryAt(now, ttl)), ":now": num(now.Unix()),
		},
		ReturnValues: types.ReturnValueAllNew,
	})
	if err != nil || !ok {
		return nil, false, err
	}
	return r.value, true, nil
}

// Persist removes a live key's expiry.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpPersist, key); err != nil {
		return false, err
	}
	_, ok, err := s.conditional(ctx, iqkvs.OpPersist, &ddb.UpdateItemInput{
		TableName:                 aws.String(s.cfg.Table),
		Key:                       keyOf(key),
		UpdateExpression:          aws.String("REMOVE #exp"),
		ConditionExpression:       aws.String(condLive),
		ExpressionAttributeNames:  exprNames("REMOVE #exp", condLive),
		ExpressionAttributeValues: map[string]types.AttributeValue{":now": num(s.now().Unix())},
	})
	return ok, err
}

// Expiration reports the key's expiry.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.guard(ctx, iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	r, err := s.get(ctx, iqkvs.OpExpiration, key, "#k, #exp")
	switch {
	case err != nil:
		return iqkvs.ExpirationInfo{}, err
	case !r.found:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case r.exp == 0:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	at := time.Unix(r.exp, 0)
	return iqkvs.ExpirationInfo{
		State: iqkvs.ExpirationScheduled, ExpiresAt: at, Remaining: max(at.Sub(s.now()), 0), Precision: time.Second,
	}, nil
}

// conflict reports a read-and-write loop that never got its write in.
func (s *Store) conflict(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: dynamodb: the key changed under every one of %d attempts", iqkvs.ErrConflict, s.cfg.CASAttempts),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
}

// errUnprocessed is a batch item DynamoDB accepted the request for and did
// not process, which it does when a partition is at capacity. It is reported
// at its position rather than retried here: a retry the caller did not ask
// for is a request the caller did not budget for.
func errUnprocessed(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: dynamodb: the service left this item unprocessed", iqkvs.ErrUnavailable),
		driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff})
}

// GetMany reads with BatchGetItem, a hundred keys a request. A key listed twice
// is asked for once, because DynamoDB refuses a request naming one twice.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	out := dst[:0]
	var unique []string
	seen := map[string]bool{}
	for _, key := range keys {
		err := s.validateKey(iqkvs.OpGetMany, key)
		out = append(out, iqkvs.GetResult{Key: key, Err: err})
		if err == nil && !seen[key] {
			seen[key] = true
			unique = append(unique, key)
		}
	}
	now := s.now()
	found := map[string]record{}
	failed := map[string]bool{}
	for _, c := range driverutil.Chunk(len(unique), maxBatchReads) {
		req := make([]map[string]types.AttributeValue, 0, c[1]-c[0])
		for _, key := range unique[c[0]:c[1]] {
			req = append(req, keyOf(key))
		}
		resp, err := s.client.BatchGetItem(ctx, &ddb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
			s.cfg.Table: {Keys: req, ConsistentRead: aws.Bool(s.cfg.ConsistentRead)},
		}})
		if err != nil {
			return out, s.wrap(iqkvs.OpGetMany, err, false)
		}
		for _, item := range resp.Responses[s.cfg.Table] {
			if k, ok := item[AttrKey].(*types.AttributeValueMemberS); ok {
				found[k.Value] = decode(item, now)
			}
		}
		for _, item := range resp.UnprocessedKeys[s.cfg.Table].Keys {
			if k, ok := item[AttrKey].(*types.AttributeValueMemberS); ok {
				failed[k.Value] = true
			}
		}
	}
	for i := range out {
		switch {
		case out[i].Err != nil:
		case failed[out[i].Key]:
			out[i].Err = errUnprocessed(iqkvs.OpGetMany)
		default:
			if r, ok := found[out[i].Key]; ok && r.found {
				out[i].Value, out[i].Found = r.value, true
			}
		}
	}
	return out, nil
}

// fullItem is the item a batch or transaction write puts: a new life, with
// the counter at one, because a put cannot read the item it replaces.
func (s *Store) fullItem(key string, value []byte, ttl time.Duration, now time.Time) map[string]types.AttributeValue {
	item := map[string]types.AttributeValue{
		AttrKey: str(key), AttrValue: bin(value), AttrVersion: num(uint64(1)), AttrLife: num(newLife()),
	}
	if ttl > 0 {
		item[AttrExpiry] = num(expiryAt(now, ttl))
	}
	return item
}

// lastOccurrence returns, for each key, the position of its last occurrence,
// which is the write a batch naming one key twice means.
func lastOccurrence(n int, keyAt func(int) string, valid func(int) bool) map[string]int {
	last := map[string]int{}
	for i := range n {
		if valid(i) {
			last[keyAt(i)] = i
		}
	}
	return last
}

// SetMany writes with BatchWriteItem, twenty-five items a request, each item
// its own write. A key named twice is written once, with its last value.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	errs := make([]error, len(items))
	for i, item := range items {
		errs[i] = s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL)
	}
	now := s.now()
	last := lastOccurrence(len(items), func(i int) string { return items[i].Key }, func(i int) bool { return errs[i] == nil })
	var reqs []types.WriteRequest
	var pos []int
	for i, item := range items {
		if errs[i] == nil && last[item.Key] == i {
			reqs = append(reqs, types.WriteRequest{PutRequest: &types.PutRequest{Item: s.fullItem(item.Key, item.Value, item.TTL, now)}})
			pos = append(pos, i)
		}
	}
	s.batchWrite(ctx, iqkvs.OpSetMany, reqs, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes keys with BatchWriteItem.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	for i, key := range keys {
		errs[i] = s.validateKey(iqkvs.OpDeleteMany, key)
	}
	last := lastOccurrence(len(keys), func(i int) string { return keys[i] }, func(i int) bool { return errs[i] == nil })
	var reqs []types.WriteRequest
	var pos []int
	for i, key := range keys {
		if errs[i] == nil && last[key] == i {
			reqs = append(reqs, types.WriteRequest{DeleteRequest: &types.DeleteRequest{Key: keyOf(key)}})
			pos = append(pos, i)
		}
	}
	s.batchWrite(ctx, iqkvs.OpDeleteMany, reqs, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

// batchWrite sends the requests a chunk at a time and records each failure at
// its item's position.
func (s *Store) batchWrite(ctx context.Context, op iqkvs.Operation, reqs []types.WriteRequest, pos []int, errs []error) {
	for _, c := range driverutil.Chunk(len(reqs), maxBatchWrites) {
		resp, err := s.client.BatchWriteItem(ctx, &ddb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{s.cfg.Table: reqs[c[0]:c[1]]},
		})
		if err != nil {
			wrapped := s.wrap(op, err, true)
			for i := c[0]; i < c[1]; i++ {
				errs[pos[i]] = wrapped
			}
			continue
		}
		unprocessed := map[string]bool{}
		for _, r := range resp.UnprocessedItems[s.cfg.Table] {
			unprocessed[requestKey(r)] = true
		}
		for i := c[0]; i < c[1]; i++ {
			if unprocessed[requestKey(reqs[i])] {
				errs[pos[i]] = errUnprocessed(op)
			}
		}
	}
}

func requestKey(r types.WriteRequest) string {
	var item map[string]types.AttributeValue
	switch {
	case r.PutRequest != nil:
		item = r.PutRequest.Item
	case r.DeleteRequest != nil:
		item = r.DeleteRequest.Key
	}
	if k, ok := item[AttrKey].(*types.AttributeValueMemberS); ok {
		return k.Value
	}
	return ""
}

// AtomicSetMany writes every item or none, with TransactWriteItems.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	now := s.now()
	last := map[string]int{}
	for i, item := range items {
		if err := s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value, item.TTL); err != nil {
			return err
		}
		last[item.Key] = i
	}
	var tx []types.TransactWriteItem
	for i, item := range items {
		if last[item.Key] == i {
			tx = append(tx, types.TransactWriteItem{Put: &types.Put{
				TableName: aws.String(s.cfg.Table), Item: s.fullItem(item.Key, item.Value, item.TTL, now),
			}})
		}
	}
	return s.transact(ctx, iqkvs.OpSetMany, tx)
}

// AtomicDeleteMany removes every key or none.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	seen := map[string]bool{}
	var tx []types.TransactWriteItem
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
		if !seen[key] {
			seen[key] = true
			tx = append(tx, types.TransactWriteItem{Delete: &types.Delete{TableName: aws.String(s.cfg.Table), Key: keyOf(key)}})
		}
	}
	return s.transact(ctx, iqkvs.OpDeleteMany, tx)
}

func (s *Store) transact(ctx context.Context, op iqkvs.Operation, tx []types.TransactWriteItem) error {
	if len(tx) == 0 {
		return nil
	}
	if len(tx) > maxTransact {
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: dynamodb: a transaction holds at most %d items and this one has %d",
			iqkvs.ErrBatchTooLarge, maxTransact, len(tx)))
	}
	if _, err := s.client.TransactWriteItems(ctx, &ddb.TransactWriteItemsInput{TransactItems: tx}); err != nil {
		return s.wrap(op, err, true)
	}
	return nil
}

// names are the expression attribute names every request uses. Each
// attribute is named through a placeholder, so that none of them can collide
// with one of DynamoDB's several hundred reserved words.
//
//nolint:gochecknoglobals // read and never written; the placeholders every request's expressions use
var names = map[string]string{
	"#k": AttrKey, "#v": AttrValue, "#ver": AttrVersion, "#life": AttrLife, "#exp": AttrExpiry,
}

// Conditions, in expression syntax. :now is the store's clock in unix
// seconds; an item whose expiry is not after it is expired, and every
// condition that asks whether a key is there asks whether it is live.
const (
	condLive           = "attribute_exists(#k) AND (attribute_not_exists(#exp) OR #exp > :now)"
	condAbsentOrLapsed = "attribute_not_exists(#k) OR (attribute_exists(#exp) AND #exp <= :now)"
	condLapsed         = "attribute_exists(#exp) AND #exp <= :now"
	condAbsentOrLive   = "attribute_not_exists(#k) OR attribute_not_exists(#exp) OR #exp > :now"
)

// record is one item as this driver reads it.
type record struct {
	found bool
	value []byte
	ver   uint64
	life  uint64
	exp   int64 // unix seconds; zero is no expiry
}

// decode reads an item, judging expiry at now. An item that has lapsed is
// absent: DynamoDB deletes it when it gets to it, which can be days.
func decode(item map[string]types.AttributeValue, now time.Time) record {
	if len(item) == 0 {
		return record{}
	}
	r := record{found: true, value: []byte{}}
	if v, ok := item[AttrValue].(*types.AttributeValueMemberB); ok && v.Value != nil {
		r.value = v.Value
	}
	r.ver = number(item[AttrVersion])
	r.life = number(item[AttrLife])
	if n, ok := item[AttrExpiry].(*types.AttributeValueMemberN); ok {
		r.exp, _ = strconv.ParseInt(n.Value, 10, 64)
	}
	if r.exp != 0 && r.exp <= now.Unix() {
		return record{}
	}
	return r
}

func number(av types.AttributeValue) uint64 {
	if n, ok := av.(*types.AttributeValueMemberN); ok {
		v, _ := strconv.ParseUint(n.Value, 10, 64)
		return v
	}
	return 0
}

func num[T int64 | uint64](n T) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(int64(n), 10)}
}

func str(s string) *types.AttributeValueMemberS { return &types.AttributeValueMemberS{Value: s} }

func bin(b []byte) *types.AttributeValueMemberB {
	if b == nil {
		b = []byte{}
	}
	return &types.AttributeValueMemberB{Value: b}
}

// keyOf is the primary key of an item.
func keyOf(key string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{AttrKey: str(key)}
}

// newLife picks the number that identifies a key's new life. It is random
// rather than counted, because there is nowhere in a table to keep a counter
// that every writer would agree on without a second request, and sixty-three
// random bits do not repeat for one key in any lifetime of a table.
func newLife() uint64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])>>1 | 1
}

// expiryAt is the expiry for a write at now: unix seconds, rounded up, so a
// key never lapses early.
func expiryAt(now time.Time, ttl time.Duration) int64 {
	at := now.Add(ttl)
	sec := at.Unix()
	if at.Nanosecond() > 0 {
		sec++
	}
	return sec
}

// valueWrite is what a write does to an item: its value, its expiry, and
// whether it continues the key's life or begins a new one.
type valueWrite struct {
	value []byte
	// exp is the expiry to set; zero with keepExpiry false removes it.
	exp        int64
	keepExpiry bool
	// fresh begins a new life; otherwise the life and the counter carry on,
	// or begin if the item has none.
	fresh bool
}

// updateInput builds the UpdateItem that writes w under key, conditioned on
// cond, returning the item as it becomes, or as it was when old is set.
func (s *Store) updateInput(key string, w valueWrite, cond string, extra map[string]types.AttributeValue, now time.Time, old bool) *ddb.UpdateItemInput {
	values := map[string]types.AttributeValue{
		":v": bin(w.value), ":one": num(uint64(1)),
	}
	expr := "SET #v = :v"
	switch {
	case w.fresh:
		values[":life"] = num(newLife())
		expr += ", #ver = :one, #life = :life"
	default:
		values[":zero"] = num(uint64(0))
		values[":life"] = num(newLife())
		expr += ", #ver = if_not_exists(#ver, :zero) + :one, #life = if_not_exists(#life, :life)"
	}
	switch {
	case w.exp != 0:
		values[":exp"] = num(w.exp)
		expr += ", #exp = :exp"
	case !w.keepExpiry:
		expr += " REMOVE #exp"
	}
	in := &ddb.UpdateItemInput{
		TableName:                aws.String(s.cfg.Table),
		Key:                      keyOf(key),
		UpdateExpression:         aws.String(expr),
		ExpressionAttributeNames: exprNames(expr, cond),
		ReturnValues:             types.ReturnValueAllNew,
	}
	if old {
		in.ReturnValues = types.ReturnValueAllOld
	}
	if cond != "" {
		values[":now"] = num(now.Unix())
		in.ConditionExpression = aws.String(cond)
		in.ReturnValuesOnConditionCheckFailure = types.ReturnValuesOnConditionCheckFailureAllOld
	}
	maps.Copy(values, extra)
	in.ExpressionAttributeValues = values
	return in
}

// exprNames returns the placeholders the expressions use, because DynamoDB
// refuses a request that declares a name it does not use.
func exprNames(exprs ...string) map[string]string {
	out := map[string]string{}
	for ph, name := range names {
		for _, e := range exprs {
			if containsPlaceholder(e, ph) {
				out[ph] = name
				break
			}
		}
	}
	return out
}

// containsPlaceholder reports whether expr names ph as a whole token, so that
// #v is not found inside #ver.
func containsPlaceholder(expr, ph string) bool {
	for i := 0; i+len(ph) <= len(expr); i++ {
		if expr[i:i+len(ph)] != ph {
			continue
		}
		end := i + len(ph)
		if end == len(expr) || !isNameByte(expr[end]) {
			return true
		}
	}
	return false
}

func isNameByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_'
}

// token is a version: the key's life and its counter.
func token(r record) iqkvs.Version {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], r.life)
	binary.BigEndian.PutUint64(b[8:], r.ver)
	return iqkvs.Version{Driver: driverName, Token: b[:]}
}

// scanInput builds one page's Scan: live items, those beginning with the
// prefix when there is one, and only the key and the expiry when the values
// are not wanted.
func (s *Store) scanInput(o iqkvs.ScanOptions, values bool, start map[string]types.AttributeValue) *ddb.ScanInput {
	filter := "attribute_not_exists(#exp) OR #exp > :now"
	vals := map[string]types.AttributeValue{":now": num(s.now().Unix())}
	if o.Prefix != "" {
		filter = "begins_with(#k, :p) AND (" + filter + ")"
		vals[":p"] = str(o.Prefix)
	}
	projection := "#k, #exp"
	if values {
		projection = "#k, #v, #ver, #life, #exp"
	}
	return &ddb.ScanInput{
		TableName:                 aws.String(s.cfg.Table),
		FilterExpression:          aws.String(filter),
		ProjectionExpression:      aws.String(projection),
		ExpressionAttributeNames:  exprNames(filter, projection),
		ExpressionAttributeValues: vals,
		ConsistentRead:            aws.Bool(s.cfg.ConsistentRead),
		ExclusiveStartKey:         start,
	}
}

// Scan enumerates the table, a page a request, in no defined order.
//
// DynamoDB reads every item of the table to answer it, and filters after
// reading, so a scan costs the whole table's read capacity whatever its prefix.
// A page is a request, so nothing is held open while the caller's loop runs.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		s.walk(ctx, o, o.Values, func(r record, key string) bool {
			entry := iqkvs.ScanEntry{Key: key}
			if o.Values {
				entry.Value, entry.Version = r.value, token(r)
			}
			return yield(entry, nil)
		}, func(err error) { yield(iqkvs.ScanEntry{}, err) })
	}
}

// Keys enumerates keys alone.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		s.walk(ctx, o, false, func(_ record, key string) bool { return yield(key, nil) },
			func(err error) { yield("", err) })
	}
}

func (s *Store) walk(ctx context.Context, o iqkvs.ScanOptions, values bool, visit func(record, string) bool, fail func(error)) {
	yielded := 0
	var start map[string]types.AttributeValue
	for {
		page, err := s.client.Scan(ctx, s.scanInput(o, values, start))
		if err != nil {
			fail(s.wrap(iqkvs.OpScan, err, false))
			return
		}
		now := s.now()
		for _, item := range page.Items {
			r := decode(item, now)
			k, ok := item[AttrKey].(*types.AttributeValueMemberS)
			if !r.found || !ok {
				continue
			}
			if !o.Unbounded && yielded >= o.Limit {
				return
			}
			yielded++
			if !visit(r, k.Value) {
				return
			}
		}
		if len(page.LastEvaluatedKey) == 0 {
			return
		}
		start = page.LastEvaluatedKey
	}
}

func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	switch {
	case o.Direction == iqkvs.Reverse:
		return fmt.Errorf("%w: dynamodb: a table scan has no order", driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Start != "" || o.End != "":
		return fmt.Errorf("%w: dynamodb: a table scan has no order, so a range has no meaning", driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Consistent:
		return fmt.Errorf("%w: dynamodb: a scan is a sequence of pages, not a snapshot", driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Cursor != "":
		return fmt.Errorf("%w: dynamodb: a scan is not resumable from a cursor", driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// NewIterator returns a cursor-shaped enumeration over the same scan.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}
	next, stop := iter.Pull2(s.Scan(ctx, o))
	return &iterator{next: next, stop: stop}, nil
}

type iterator struct {
	next  func() (iqkvs.ScanEntry, error, bool)
	stop  func()
	entry iqkvs.ScanEntry
	err   error
	done  bool
}

// Next advances to the next entry and reports whether there is one.
func (it *iterator) Next(context.Context) bool {
	if it.done {
		return false
	}
	entry, err, ok := it.next()
	if !ok || err != nil {
		it.err, it.done = err, true
		it.stop()
		return false
	}
	it.entry = entry
	return true
}

// Key returns the current entry's key.
func (it *iterator) Key() string { return it.entry.Key }

// Value returns the current entry's value.
func (it *iterator) Value() []byte { return it.entry.Value }

// Version returns the current entry's version.
func (it *iterator) Version() iqkvs.Version { return it.entry.Version }

// Err returns the error that ended the iteration, if one did.
func (it *iterator) Err() error { return it.err }

// Close releases the iterator.
func (it *iterator) Close() error {
	if !it.done {
		it.done = true
		it.stop()
	}
	return nil
}
