package dynamodb

import (
	"context"
	"fmt"
	"iter"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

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
