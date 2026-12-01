package dynamodb

import (
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/iqhive/iqkvs"
)

// The request builders are what `make verify` can hold without a server: every
// placeholder an expression uses is declared, none that it does not use is,
// and the conditions say what the operations need them to.

func testStore() *Store {
	return &Store{cfg: &Config{Table: "t", Clock: func() time.Time { return time.Unix(1000, 0) }, CASAttempts: 1}}
}

func declared(t *testing.T, exprs []string, names map[string]string, values map[string]types.AttributeValue) {
	t.Helper()
	all := strings.Join(exprs, " ")
	for ph := range names {
		if !containsPlaceholder(all, ph) {
			t.Errorf("the name %s is declared and no expression uses it", ph)
		}
	}
	for ph := range values {
		if !strings.Contains(all, ph) {
			t.Errorf("the value %s is declared and no expression uses it", ph)
		}
	}
	for _, field := range strings.FieldsFunc(all, func(r rune) bool { return r != '#' && r != ':' && r != '_' && (r < 'a' || r > 'z') }) {
		switch {
		case strings.HasPrefix(field, "#"):
			if _, ok := names[field]; !ok {
				t.Errorf("the expression uses %s and does not declare it", field)
			}
		case strings.HasPrefix(field, ":"):
			if _, ok := values[field]; !ok {
				t.Errorf("the expression uses %s and does not declare it", field)
			}
		}
	}
}

func TestUpdateInputsDeclareExactlyWhatTheyUse(t *testing.T) {
	s := testStore()
	now := s.now()
	for name, tc := range map[string]struct {
		w     valueWrite
		cond  string
		extra map[string]types.AttributeValue
	}{
		"set":         {valueWrite{value: []byte("v")}, condAbsentOrLive, nil},
		"set expiry":  {valueWrite{value: []byte("v"), exp: 5000}, condAbsentOrLive, nil},
		"new life":    {valueWrite{value: []byte("v"), fresh: true}, condLapsed, nil},
		"keep expiry": {valueWrite{value: []byte("v"), keepExpiry: true}, condLive, nil},
		"at version": {valueWrite{value: []byte("v")}, condAtVersion, map[string]types.AttributeValue{
			":elife": num(uint64(1)), ":ever": num(uint64(2)),
		}},
		"unconditional": {valueWrite{value: []byte("v")}, "", nil},
	} {
		t.Run(name, func(t *testing.T) {
			in := s.updateInput("k", tc.w, tc.cond, tc.extra, now, false)
			declared(t, []string{aws.ToString(in.UpdateExpression), aws.ToString(in.ConditionExpression)},
				in.ExpressionAttributeNames, in.ExpressionAttributeValues)
			expr := aws.ToString(in.UpdateExpression)
			switch {
			case tc.w.exp != 0 && !strings.Contains(expr, "#exp = :exp"):
				t.Errorf("an expiry is not set: %s", expr)
			case tc.w.exp == 0 && !tc.w.keepExpiry && !strings.Contains(expr, "REMOVE #exp"):
				t.Errorf("a write without an expiry does not remove one: %s", expr)
			case tc.w.keepExpiry && strings.Contains(expr, "#exp"):
				t.Errorf("a write that keeps the expiry touches it: %s", expr)
			}
			if tc.w.fresh == strings.Contains(expr, "if_not_exists") {
				t.Errorf("fresh=%v and the expression is %s", tc.w.fresh, expr)
			}
		})
	}
}

// #v must not be found inside #ver, or a request would declare a name it does
// not use and DynamoDB would refuse it.
func TestPlaceholdersMatchWholeTokens(t *testing.T) {
	if containsPlaceholder("SET #ver = :one", "#v") {
		t.Error("#v was found inside #ver")
	}
	if !containsPlaceholder("SET #v = :v", "#v") {
		t.Error("#v was not found")
	}
	if got := exprNames("#k, #exp"); len(got) != 2 {
		t.Errorf("a projection of two names declared %v", got)
	}
}

func TestExpiryIsJudgedAtTheStoresClock(t *testing.T) {
	now := time.Unix(1000, 0)
	item := func(exp int64) map[string]types.AttributeValue {
		m := map[string]types.AttributeValue{AttrKey: str("k"), AttrValue: bin([]byte("v")), AttrVersion: num(uint64(1)), AttrLife: num(uint64(7))}
		if exp != 0 {
			m[AttrExpiry] = num(exp)
		}
		return m
	}
	if r := decode(item(0), now); !r.found {
		t.Error("an item with no expiry is absent")
	}
	if r := decode(item(1001), now); !r.found {
		t.Error("an item expiring after now is absent")
	}
	if r := decode(item(1000), now); r.found {
		t.Error("an item expiring at now is present")
	}
	if got := expiryAt(time.Unix(1000, 1), time.Second); got != 1002 {
		t.Errorf("an expiry was rounded to %d, not up", got)
	}
	if got := expiryAt(time.Unix(1000, 0), time.Second); got != 1001 {
		t.Errorf("a whole-second expiry became %d", got)
	}
}

func TestTheSchemaIsChecked(t *testing.T) {
	good := &types.TableDescription{
		KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
		AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS}},
	}
	if err := schemaMatches(good); err != nil {
		t.Errorf("the default schema was refused: %v", err)
	}
	for name, bad := range map[string]*types.TableDescription{
		"a sort key too": {
			KeySchema:            append(good.KeySchema, types.KeySchemaElement{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange}),
			AttributeDefinitions: good.AttributeDefinitions,
		},
		"a number key": {
			KeySchema:            good.KeySchema,
			AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeN}},
		},
		"another name": {
			KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash}},
			AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeS}},
		},
	} {
		if err := schemaMatches(bad); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// A life is never zero, so a version token is never the zero token, and two
// lives drawn in a row differ.
func TestLivesAreDistinct(t *testing.T) {
	seen := map[uint64]bool{}
	for range 1000 {
		l := newLife()
		if l == 0 || seen[l] {
			t.Fatalf("a life of %d repeated or was zero", l)
		}
		seen[l] = true
	}
}

// A key that is not UTF-8 is refused before a request, because the SDK would
// send its bytes as replacement characters and two keys could name one item.
func TestKeysMustBeUTF8(t *testing.T) {
	s := testStore()
	if err := s.validateKey(iqkvs.OpGet, "caf\xc3\xa9"); err != nil {
		t.Errorf("a UTF-8 key was refused: %v", err)
	}
	for _, key := range []string{"\xff", "a\xc3", string([]byte{0xed, 0xa0, 0x80})} {
		if err := s.validateKey(iqkvs.OpGet, key); err == nil {
			t.Errorf("%q was accepted", key)
		}
	}
}
