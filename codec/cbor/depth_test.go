package cbor

import (
	"math/big"
	"reflect"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
)

// TestATypeThatBoundsItsDepthIsNotWalked holds shallow to what it is for:
// the types a program stores, records of scalars, strings, times, slices and
// maps, bound their own depth, and Encode writes them without walking what it
// wrote, while a type that does not bound its depth is walked.
func TestATypeThatBoundsItsDepthIsNotWalked(t *testing.T) {
	type record struct {
		Name string
		At   time.Time
		N    *big.Int
		Tags []string
		Meta map[string][]int
		Raw  []byte
	}
	type recursive struct{ Next *recursive }
	type selfEncoding struct{ Raw cbor.RawMessage }
	type tagged struct{ T cbor.Tag }

	deep := reflect.TypeFor[int]()
	for range maxNesting + 1 {
		deep = reflect.SliceOf(deep)
	}

	for _, c := range []struct {
		t       reflect.Type
		shallow bool
	}{
		{reflect.TypeFor[record](), true},
		{reflect.TypeFor[map[string]record](), true},
		{reflect.TypeFor[int](), true},
		{reflect.TypeFor[any](), false},
		{reflect.TypeFor[map[string]any](), false},
		{reflect.TypeFor[recursive](), false},
		{reflect.TypeFor[selfEncoding](), false},
		{reflect.TypeFor[tagged](), false},
		{deep, false},
	} {
		if got := shallow(c.t); got != c.shallow {
			t.Errorf("%v: shallow is %v", c.t, got)
		}
	}
}

// TestATypeThatHoldsNoInterfaceIsNotDecodedWhenWritten holds concrete to what
// it is for: a type with no interface anywhere in what the library writes of
// it cannot hold a map whose key type is an interface, and Encode writes it
// without decoding what it wrote, while a type with one somewhere is decoded.
func TestATypeThatHoldsNoInterfaceIsNotDecodedWhenWritten(t *testing.T) {
	type record struct {
		Name string
		At   time.Time
		Meta map[string][]int
		Next *record
	}
	type withAny struct {
		Name  string
		Extra any
	}
	type selfEncoding struct{ Raw cbor.RawMessage }

	for _, c := range []struct {
		t        reflect.Type
		concrete bool
	}{
		{reflect.TypeFor[record](), true},
		{reflect.TypeFor[map[string]record](), true},
		{reflect.TypeFor[selfEncoding](), true},
		{reflect.TypeFor[any](), false},
		{reflect.TypeFor[map[any]int](), false},
		{reflect.TypeFor[[]map[string]any](), false},
		{reflect.TypeFor[withAny](), false},
		{reflect.TypeFor[cbor.Tag](), false},
	} {
		if got := concrete(c.t); got != c.concrete {
			t.Errorf("%v: concrete is %v", c.t, got)
		}
	}
}
