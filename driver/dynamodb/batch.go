package dynamodb

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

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
	out := dst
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
	added := out[len(dst):]
	for i := range added {
		switch {
		case added[i].Err != nil:
		case failed[added[i].Key]:
			added[i].Err = errUnprocessed(iqkvs.OpGetMany)
		default:
			if r, ok := found[added[i].Key]; ok && r.found {
				added[i].Value, added[i].Found = r.value, true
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
		}, sendOnce)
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
	if _, err := s.client.TransactWriteItems(ctx, &ddb.TransactWriteItemsInput{TransactItems: tx}, sendOnce); err != nil {
		return s.wrap(op, err, true)
	}
	return nil
}
