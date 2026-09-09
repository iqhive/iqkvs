package dynamodb

import (
	"crypto/rand"
	"encoding/binary"
	"maps"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/iqhive/iqkvs"
)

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
