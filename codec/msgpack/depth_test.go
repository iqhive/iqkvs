package msgpack

import (
	"reflect"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

// TestATypeThatBoundsItsDepthIsNotWalked holds shallow to what it is for:
// the types a program stores, records of scalars, strings, times, slices and
// maps, bound their own depth, and Encode writes them without walking what it
// wrote, while a type that does not bound its depth is walked.
func TestATypeThatBoundsItsDepthIsNotWalked(t *testing.T) {
	type record struct {
		Name string
		At   time.Time
		Tags []string
		Meta map[string][]int
		Raw  []byte
		Ptr  *int
	}
	type recursive struct{ Next *recursive }
	type selfEncoding struct{ Raw msgpack.RawMessage }
	type nested [MaxNesting][]int // an array of slices: two levels

	deepType := reflect.TypeFor[int]()
	for range MaxNesting + 1 {
		deepType = reflect.SliceOf(deepType)
	}

	for _, c := range []struct {
		t       reflect.Type
		shallow bool
	}{
		{reflect.TypeFor[record](), true},
		{reflect.TypeFor[map[string]record](), true},
		{reflect.TypeFor[nested](), true},
		{reflect.TypeFor[int](), true},
		{reflect.TypeFor[any](), false},
		{reflect.TypeFor[map[string]any](), false},
		{reflect.TypeFor[recursive](), false},
		{reflect.TypeFor[selfEncoding](), false},
		{deepType, false},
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
	type hidden struct {
		Name  string
		extra any //nolint:unused // not written, and so not looked into
	}
	type selfEncoding struct{ Raw msgpack.RawMessage }

	for _, c := range []struct {
		t        reflect.Type
		concrete bool
	}{
		{reflect.TypeFor[record](), true},
		{reflect.TypeFor[map[string]record](), true},
		{reflect.TypeFor[hidden](), true},
		{reflect.TypeFor[selfEncoding](), true},
		{reflect.TypeFor[any](), false},
		{reflect.TypeFor[map[any]int](), false},
		{reflect.TypeFor[[]map[string]any](), false},
		{reflect.TypeFor[withAny](), false},
		{reflect.TypeFor[*withAny](), false},
	} {
		if got := concrete(c.t); got != c.concrete {
			t.Errorf("%v: concrete is %v", c.t, got)
		}
	}
}
