package dynamodb

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// sendOnce is the option every write is sent with. The SDK would otherwise send
// a write again after a failure that leaves nobody able to say whether the first
// was applied: a conditional write then fails the condition its own first
// attempt made false, an increment is counted twice, and a delete takes a key
// another client has created since. It is an option of the call rather than of
// the client so that it holds for a lent client too, and leaves the retries the
// caller configured to reads.
func sendOnce(o *ddb.Options) { o.Retryer = aws.NopRetryer{} }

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
		out, err := s.client.UpdateItem(ctx, s.updateInput(key, w, condAbsentOrLive, nil, now, old), sendOnce)
		if err == nil {
			return decode(out.Attributes, now), nil
		}
		if !conditionFailed(err) {
			return record{}, s.wrap(op, err, true)
		}
		// The item is there and has lapsed: a new life, on the condition
		// that it is still lapsed.
		w.fresh, w.keepExpiry = true, false
		_, err = s.client.UpdateItem(ctx, s.updateInput(key, w, condLapsed, nil, now, old), sendOnce)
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
	_, err := s.client.DeleteItem(ctx, &ddb.DeleteItemInput{TableName: aws.String(s.cfg.Table), Key: keyOf(key)}, sendOnce)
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
	out, err := s.client.UpdateItem(ctx, in, sendOnce)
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
	}, sendOnce)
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
