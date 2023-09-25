package codec

import (
	"bytes"
	"cmp"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/iqhive/iqkvs"
)

// gobMaxDepth is the deepest Decode reads a gob value: how many structs,
// arrays, slices, maps and interface values may be open at once.
//
// gob decodes a nested value by recursion and has no limit of its own. When
// this was written its stack grew by 268 megabytes to decode a value a million
// levels deep, which is two megabytes of input, and a value deep enough to take
// the stack past Go's limit, a gigabyte by default, ends the program rather than
// panicking. The walk recurses too. So a value nested past this depth is
// refused, though gob's encoder writes one and gob reads it, and Gob's
// documentation says so. The value is not the only thing gob recurses over:
// it compiles decoders by recursion too. gobMaxDecoders bounds the struct
// decoders it compiles for the fields it reads; gob bounds those it compiles
// for the fields it skips itself, nesting them no more than 10,000 deep.
const gobMaxDepth = 10_000

// gobMaxDecoders is the most pairs of a struct type the stream defines and a
// Go struct type gob reads it into that Decode lets gob compile decoders for
// in one stream.
//
// Before gob reads a value it compiles a decoder for the value's type, and it
// compiles the decoder for a struct by recursion into the decoder for each
// field it reads, with no limit of its own. It keeps each decoder it compiles
// for the rest of the stream, keyed by the Go type as the program names it
// rather than by its base type, so it recurses at most once for each pair and
// name: the value's own struct, read through a pointer, is compiled once more
// when a field reads it as the struct. But a stream may define struct types
// that chain one inside another, each with a field of the next, and a Go type
// that is recursive through a struct field, such as a linked list's, reads
// every one of them. The recursion is then as deep as the chain is long,
// whatever the value holds. When this was written a chain of 100,000 struct
// types, two megabytes of input, grew gob's stack by 268 megabytes. So a
// stream whose struct types would take decoders for more pairs than this is
// refused, though gob reads it, and Gob's documentation says so.
//
// gob also compiles a decoder for each struct type in a field it skips, one
// the Go struct has no exported field of that name for, and those are not
// counted: it compiles at most one for each struct type the stream defines,
// and nests them no more than 10,000 deep of its own accord.
const gobMaxDecoders = 10_000

// gobMaxName is the longest name of an interface value's type gob reads.
const gobMaxName = 1024

// The type ids of gob's basic types, and the lowest id a stream may define.
const (
	gobIDBool      = 1
	gobIDInt       = 2
	gobIDUint      = 3
	gobIDFloat     = 4
	gobIDBytes     = 5
	gobIDString    = 6
	gobIDComplex   = 7
	gobIDInterface = 8
	gobIDFirstUser = 64
)

var (
	// errGob is what checkGob refuses a value with when a count or length in
	// it states more than follows it, or when it is not what gob's encoder
	// writes for the type it is read into. It gives no further reason,
	// because the reason would be about bytes gob has not been shown and says
	// nothing a caller can act on.
	errGob = errors.New("the stream states more than it carries, or is not what gob writes for this type")
	// errGobDepth is what checkGob refuses a value nested past gobMaxDepth
	// with.
	errGobDepth = errors.New("the value nests more than 10,000 levels deep, which this package does not read")
	// errGobDecoders is what checkGob refuses a stream with when its struct
	// types would have gob compile decoders for more than gobMaxDecoders
	// pairs of a struct type the stream defines and a Go struct.
	errGobDecoders = errors.New("the stream's struct types would need more than 10,000 decoders, which this package does not read")
	// errGobName is what checkGob refuses an interface value with when gob
	// would not decode it: no type is registered with gob under its name, or
	// the registered type is not one the stream's type for it can be read
	// into.
	errGobName = errors.New("an interface value names a type that is not registered with gob, or holds a value that type does not read")
	// errGobPanic is what Decode returns when gob's decoder panics.
	errGobPanic = errors.New("the decoder panicked on the stream")
	// errGobUnwritable is what Encode refuses a stream gob wrote with when
	// the walk refuses it for a reason other than its depth or its decoders.
	errGobUnwritable = errors.New("the encoding is not one this package reads")
)

// gobWritable reports, as [iqkvs.ErrInvalidArgument], a stream gob's encoder
// wrote that Decode would refuse to read into t, which is the checks Decode
// makes before it decodes. Encode runs it on a stream long enough to nest past
// gobMaxDepth, each level of which takes at least a byte, so that it does not
// write a value it would refuse on every read.
func gobWritable(src []byte, t reflect.Type) error {
	err := gobMessages(src)
	if err == nil {
		err = checkGob(src, t)
	}
	if err == nil {
		return nil
	}
	reason := errGobUnwritable
	for _, known := range []error{errGobDepth, errGobDecoders} {
		if errors.Is(err, known) {
			reason = known
		}
	}
	return fmt.Errorf("%w: gob: %w", iqkvs.ErrInvalidArgument, reason)
}

// gobDecode runs gob's decoder on src into v, and returns a panic in it as
// errGobPanic.
//
// gob raises its own errors as panics and recovers them, and raises again any
// other panic, such as reflect's when a field the stream names is promoted
// through a nil embedded pointer in the Go struct, or the runtime's when a map
// key it decoded cannot be hashed. The panic's value is not kept, because it
// may describe the value. Every lock gob takes is released by a deferred call,
// so nothing is left held when the panic is recovered, and the decoder is not
// used again.
func gobDecode(src []byte, v any) (err error) {
	defer func() {
		if recover() != nil {
			err = errGobPanic
		}
	}()
	return gob.NewDecoder(bytes.NewReader(src)).Decode(v)
}

// gobMessages walks a gob stream by the lengths of its messages and refuses one
// that states more bytes than follow it.
//
// A gob stream is a sequence of messages, each an unsigned integer stating its
// length and then that many bytes, and the decoder reads the stream only that
// way, one message after another, so the lengths walked here are the ones it
// would read. It reads a message by allocating the length stated, up to ten
// megabytes at a time, and only then finds out whether the bytes are there.
// The walk goes to the end of the input rather than stopping at the value's own
// message, because gob reads another message when the one it is decoding ends
// where an interface value's type is to be read. It stops without a verdict at
// a length it cannot read, which gob refuses before allocating for it.
func gobMessages(src []byte) error {
	for i := 0; i < len(src); {
		n, width, ok := gobUint(src[i:])
		if !ok {
			return nil
		}
		i += width
		if n > uint64(len(src)-i) { //nolint:gosec // G115: i is at most len(src), so this is not negative
			return corrupt("invalid gob", errors.New("a message states more bytes than follow it"))
		}
		i += int(n) //nolint:gosec // G115: n is at most len(src)-i here
	}
	return nil
}

// gobUint reads an unsigned integer as gob writes it: a byte below 0x80 is the
// value, and any other is the negated count of big-endian bytes that follow.
func gobUint(b []byte) (x uint64, width int, ok bool) {
	if len(b) == 0 {
		return 0, 0, false
	}
	if b[0] < 0x80 {
		return uint64(b[0]), 1, true
	}
	n := 0x100 - int(b[0]) // the byte read as an int8, negated
	if n > 8 || n > len(b)-1 {
		return 0, 0, false
	}
	for _, c := range b[1 : 1+n] {
		x = x<<8 | uint64(c)
	}
	return x, 1 + n, true
}

// gobSigned turns an unsigned integer gob read into the signed one it stands
// for: the low bit is the sign, and the rest is the value or its complement.
func gobSigned(x uint64) int64 {
	if x&1 != 0 {
		return ^int64(x >> 1)
	}
	return int64(x >> 1)
}

// checkGob walks one gob value as gob's decoder would read it into a t, and
// refuses it if any count or length in it states more than the bytes after it
// carry.
//
// gob allocates for a slice's length and a map's count before it reads what
// they count: up to ten megabytes for a slice's, and for a map's as much as the
// map's type makes of it, which for a map[string]bool came to 447 megabytes out
// of twenty-three bytes. So a slice's length is held to the bytes left in the
// stream, and a map's count to half of them, since an element takes at least a
// byte and a pair two, and every element counted is then walked, so the counts
// gob acts on add up to no more than the stream's length. gob itself refuses a
// string's, a byte slice's or an encoded value's length longer than the
// message it is in before it allocates for it, and an array's count other than
// the array's length, so none of those amplify; the walk holds them as well, so
// that it reads the stream in step with gob.
// The type definitions a stream carries are walked the same way, since gob
// decodes them with the same decoder, and a struct's list of fields is a slice.
//
// What the walk reads has to be what gob reads, or gob would act on a count the
// walk took for something else. gob reads an interface value it skips
// differently from one it decodes: it reads the skipped one's type and skips
// its value by the byte count before it, and it reads the decoded one's value
// through and ignores the byte count, which its encoder writes for only the
// first part of a value that defines a type partway through. gob skips a
// struct field when the Go struct it reads into has no exported field of that
// name, and decodes the rest. So the walk follows t as gob does, field by name,
// and follows the type gob decodes each interface value into, which it asks
// gob for ([gobWalk.concrete]) wherever a struct is part of the value's type.
//
// It is stricter than gob in ways gob's encoder never tests: a struct must end
// with its terminator, a type definition must define one kind of type, a field
// must have a name, and the type of each value it reads, and the element and
// key types of an interface value's type, must be basic types or ones the
// stream defines. It also refuses a value nested past gobMaxDepth, which gob's
// encoder does write, with errGobDepth, and a stream whose struct types would
// have gob compile decoders for more than gobMaxDecoders pairs of a struct
// type the stream defines and a Go struct ([gobWalk.compiles]), with
// errGobDecoders.
func checkGob(src []byte, t reflect.Type) error {
	w := gobWalk{src: src}
	id, err := w.typeSequence(false)
	if err == nil {
		err = w.compiles(id, t)
	}
	if err == nil {
		err = w.top(id, gobCtx{goType: gobBase(t)})
	}
	if err != nil {
		return corrupt("invalid gob", err)
	}
	return nil
}

// gobWalk is the state of one walk: where it is in the stream, and the types
// the stream has defined so far.
type gobWalk struct {
	src   []byte
	next  int    // where the next message's length is
	buf   []byte // what is left of the message being read
	types map[int32]*gobWire
	// fields caches, for a struct type the stream defines and a Go struct it
	// is read into, what gob reads each of its fields into.
	fields map[gobFieldsKey][]gobGoField
	depth  int
	// structTypes is how many struct types the stream has defined so far.
	structTypes int
	// compiled holds each pair of a type the stream defines and a Go type
	// that compiles has followed, and decoders counts the pairs of a struct
	// type and a Go struct among them; pairs is what compiles works from.
	compiled map[gobFieldsKey]bool
	decoders int
	pairs    []gobFieldsKey
	// ids and stack are what typesOf and findStructs collect into and work
	// from, and links what findStructs collects too, kept so that each call
	// does not allocate them again, and mark tells the types one call has
	// visited from those an earlier one did.
	ids, stack []int32
	links      []gobLink
	mark       uint32
}

// gobLink is one type the stream defines, of, that another, in, is made of:
// its element or key type.
type gobLink struct{ of, in int32 }

// gobWire is a type a stream defines.
type gobWire struct {
	kind gobKind
	// method is, for gobEncoded, the field of gob's wireType that defined
	// the type: 4 for a GobEncoder, 5 for a BinaryMarshaler and 6 for a
	// TextMarshaler, which gob matches against the Go type's methods.
	method uint8
	// structs is whether a struct is part of the type, outside the values of
	// interfaces in it: 0 when findStructs has not found out, 1 when not, and
	// 2 when one is.
	structs uint8
	mark    uint32 // the last call of typesOf or findStructs that visited the type
	elem    int32  // an array's, a slice's or a map's element type
	key     int32  // a map's key type
	length  int64  // an array's length
	fields  []gobWireField
}

type gobKind uint8

const (
	gobArray gobKind = iota + 1
	gobSlice
	gobStruct
	gobMap
	gobEncoded // a GobEncoder, BinaryMarshaler or TextMarshaler, sent as bytes
)

type gobWireField struct {
	name string
	id   int32
}

type gobFieldsKey struct {
	id int32
	t  reflect.Type
}

// gobGoField is what gob reads one field of a stream's struct into: nothing,
// when the Go struct has no exported field of that name, or a value of goType.
type gobGoField struct {
	skipped bool
	goType  reflect.Type
}

// gobCtx is how gob reads the value the walk is at.
type gobCtx struct {
	// skip is set when gob skips the value rather than decoding it: the value
	// is a field the Go struct has no exported field of that name for, or is
	// inside one.
	skip bool
	// goType is the Go type gob decodes the value into. It is nil inside an
	// interface value whose type has no struct in it, where the Go type does
	// not change what gob reads, and for a Go type that is a cycle of
	// pointers, which gob refuses.
	goType reflect.Type
}

// remaining is what is left of the stream: this message and every one after.
func (w *gobWalk) remaining() uint64 {
	return uint64(len(w.buf) + len(w.src) - w.next) //nolint:gosec // G115: a sum of lengths
}

// uint reads an unsigned integer from the message, as gob reads a count, a
// field number or a basic value.
func (w *gobWalk) uint() (uint64, error) {
	x, width, ok := gobUint(w.buf)
	if !ok {
		return 0, errGob
	}
	w.buf = w.buf[width:]
	return x, nil
}

// bytes reads a length and that many bytes, as gob reads a string, a byte
// slice, an encoded value and a name.
func (w *gobWalk) bytes() ([]byte, error) {
	n, err := w.uint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(w.buf)) {
		return nil, errGob
	}
	b := w.buf[:n]
	w.buf = w.buf[n:]
	return b, nil
}

// int32 reads an integer that gob decodes into a typeId, which it refuses when
// the integer does not fit.
func (w *gobWalk) int32() (int32, error) {
	x, err := w.uint()
	if err != nil {
		return 0, err
	}
	v := gobSigned(x)
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, errGob
	}
	return int32(v), nil
}

// recvMessage moves the walk to the next message, as gob does when it wants a
// type id and the message it is reading is used up.
func (w *gobWalk) recvMessage() error {
	n, width, ok := gobUint(w.src[w.next:])
	if !ok || n > uint64(len(w.src)-w.next-width) { //nolint:gosec // G115: width is at most len(src)-next
		return errGob
	}
	start := w.next + width
	w.next = start + int(n) //nolint:gosec // G115: n is at most what is left
	w.buf = w.src[start:w.next]
	return nil
}

// typeSequence reads the type definitions before a value and returns the
// value's type id, as gob's decodeTypeSequence does. At the top of the stream
// each definition is a message of its own. Inside an interface value, the
// definitions of its concrete type may follow in the same message, each
// followed by a byte count gob does not use, or come in messages of their own.
func (w *gobWalk) typeSequence(inInterface bool) (int32, error) {
	for {
		if len(w.buf) == 0 {
			if err := w.recvMessage(); err != nil {
				return 0, err
			}
		}
		x, err := w.uint()
		if err != nil {
			return 0, err
		}
		id := int32(gobSigned(x)) //nolint:gosec // G115: gob truncates a type id to 32 bits the same way
		if id >= 0 {
			return id, nil
		}
		if err := w.recvType(-id); err != nil {
			return 0, err
		}
		if len(w.buf) > 0 {
			if !inInterface {
				return 0, errGob
			}
			if _, err := w.uint(); err != nil {
				return 0, err
			}
		}
	}
}

// bootStruct reads a struct of one of gob's own type-definition types, which
// has n fields, calling field with the number of each field present.
func (w *gobWalk) bootStruct(n int, field func(int) error) error {
	fieldnum := -1
	for {
		delta, err := w.uint()
		if err != nil {
			return err
		}
		if delta == 0 {
			return nil
		}
		if delta > uint64(n-1-fieldnum) { //nolint:gosec // G115: fieldnum is below n
			return errGob
		}
		fieldnum += int(delta) //nolint:gosec // G115: delta is at most n here
		if err := field(fieldnum); err != nil {
			return err
		}
	}
}

// recvType reads the definition of the type id, which is gob's wireType: a
// struct of seven pointers, one for each kind of type, each to a struct of its
// own.
func (w *gobWalk) recvType(id int32) error {
	if id < gobIDFirstUser || w.types[id] != nil {
		return errGob
	}
	wt := new(gobWire)
	kinds := 0
	err := w.bootStruct(7, func(field int) error {
		kinds++
		switch field {
		case 0: // arrayType: CommonType, Elem, Len
			wt.kind = gobArray
			return w.bootStruct(3, func(f int) (err error) {
				switch f {
				case 0:
					err = w.commonType()
				case 1:
					wt.elem, err = w.int32()
				default:
					var x uint64
					x, err = w.uint()
					wt.length = gobSigned(x)
				}
				return err
			})
		case 1: // sliceType: CommonType, Elem
			wt.kind = gobSlice
			return w.bootStruct(2, func(f int) (err error) {
				if f == 0 {
					return w.commonType()
				}
				wt.elem, err = w.int32()
				return err
			})
		case 2: // structType: CommonType, Field []fieldType
			wt.kind = gobStruct
			return w.bootStruct(2, func(f int) error {
				if f == 0 {
					return w.commonType()
				}
				return w.fieldTypes(wt)
			})
		case 3: // mapType: CommonType, Key, Elem
			wt.kind = gobMap
			return w.bootStruct(3, func(f int) (err error) {
				switch f {
				case 0:
					err = w.commonType()
				case 1:
					wt.key, err = w.int32()
				default:
					wt.elem, err = w.int32()
				}
				return err
			})
		default: // gobEncoderType, for each of the three: CommonType
			wt.kind = gobEncoded
			wt.method = uint8(field) //nolint:gosec // G115: field is 4, 5 or 6 here
			return w.bootStruct(1, func(int) error { return w.commonType() })
		}
	})
	if err != nil {
		return err
	}
	if kinds != 1 {
		return errGob
	}
	if w.types == nil {
		w.types = make(map[int32]*gobWire)
	}
	w.types[id] = wt
	if wt.kind == gobStruct {
		w.structTypes++
	}
	return nil
}

// commonType reads gob's CommonType: a name, and the type's id again.
func (w *gobWalk) commonType() error {
	return w.bootStruct(2, func(f int) error {
		if f == 0 {
			_, err := w.bytes()
			return err
		}
		_, err := w.int32()
		return err
	})
}

// fieldTypes reads a structType's []fieldType, each a name and a type id.
func (w *gobWalk) fieldTypes(wt *gobWire) error {
	n, err := w.uint()
	if err != nil {
		return err
	}
	if n > uint64(len(w.buf)) {
		return errGob
	}

	for remaining2 := n; remaining2 > 0; remaining2-- {

		if len(w.buf) == 0 {
			return errGob
		}
		var field gobWireField
		err := w.bootStruct(2, func(f int) (err error) {
			switch f {
			case 0:
				var name []byte
				name, err = w.bytes()
				field.name = string(name)
			default:
				field.id, err = w.int32()
			}
			return err
		})
		if err != nil {
			return err
		}
		if field.name == "" {
			return errGob
		}
		wt.fields = append(wt.fields, field)

	}

	return nil
}

// top reads a value gob decodes by itself, the stream's value or an interface
// value's: a struct as it is, and anything else after a zero field number.
func (w *gobWalk) top(id int32, c gobCtx) error {
	if wt := w.types[id]; wt != nil && wt.kind == gobStruct {
		return w.structValue(id, wt, c)
	}
	delta, err := w.uint()
	if err != nil {
		return err
	}
	if delta != 0 {
		return errGob
	}
	return w.value(id, c)
}

// value reads one value of type id.
func (w *gobWalk) value(id int32, c gobCtx) error {
	switch id {
	case gobIDBool, gobIDInt, gobIDUint, gobIDFloat:
		_, err := w.uint()
		return err
	case gobIDComplex:
		if _, err := w.uint(); err != nil {
			return err
		}
		_, err := w.uint()
		return err
	case gobIDBytes, gobIDString:
		_, err := w.bytes()
		return err
	case gobIDInterface:
		return w.iface(c)
	}
	wt := w.types[id]
	if wt == nil {
		return errGob
	}
	switch wt.kind {
	case gobEncoded:
		_, err := w.bytes()
		return err
	case gobStruct:
		return w.structValue(id, wt, c)
	case gobMap:
		key, elem, err := c.mapOf()
		if err != nil {
			return err
		}
		return w.nested(func() error {
			n, err := w.uint()
			if err != nil {
				return err
			}
			if n > w.remaining()/2 {
				return errGob
			}

			for remaining3 := n; remaining3 > 0; remaining3-- {

				if err := w.value(wt.key, key); err != nil {
					return err
				}
				if err := w.value(wt.elem, elem); err != nil {
					return err
				}

			}

			return nil
		})
	default: // gobArray, gobSlice
		elem, err := c.elemOf(wt.kind)
		if err != nil {
			return err
		}
		return w.nested(func() error {
			n, err := w.uint()
			if err != nil {
				return err
			}
			if wt.kind == gobArray && n != uint64(wt.length) { //nolint:gosec // G115: a negative length matches no count
				return errGob
			}
			if n > w.remaining() {
				return errGob
			}

			for remaining4 := n; remaining4 > 0; remaining4-- { // gob refuses an element that would begin past the end of
				// the message, whatever comes after it.

				if len(w.buf) == 0 {
					return errGob
				}
				if err := w.value(wt.elem, elem); err != nil {
					return err
				}

			}

			return nil
		})
	}
}

// nested runs f one level deeper, and refuses to go past gobMaxDepth.
func (w *gobWalk) nested(f func() error) error {
	if w.depth == gobMaxDepth {
		return errGobDepth
	}
	w.depth++
	err := f()
	w.depth--
	return err
}

// structValue reads a struct: field numbers, each the difference from the one
// before, and each followed by its field's value, and then a zero.
//
// The walk knows the Go type of every value gob decodes that has a struct in
// its type, so a struct gob decodes has a Go type here. It refuses the struct
// when that Go type is not a struct, or is a cycle of pointers, both of which
// gob refuses too.
func (w *gobWalk) structValue(id int32, wt *gobWire, c gobCtx) error {
	var goFields []gobGoField
	if !c.skip {
		if c.goType == nil || c.goType.Kind() != reflect.Struct {
			return errGob
		}
		goFields = w.goFields(id, wt, c.goType)
	}
	return w.nested(func() error {
		fieldnum := -1
		for {
			delta, err := w.uint()
			if err != nil {
				return err
			}
			if delta == 0 {
				return nil
			}
			if delta > uint64(len(wt.fields)-1-fieldnum) {
				return errGob
			}
			fieldnum += int(delta) //nolint:gosec // G115: delta is at most len(fields) here
			fc := gobCtx{skip: c.skip}
			if !c.skip {
				switch {
				case goFields[fieldnum].skipped:
					fc.skip = true
				default:
					fc.goType = goFields[fieldnum].goType
				}
			}
			if err := w.value(wt.fields[fieldnum].id, fc); err != nil {
				return err
			}
		}
	})
}

// goFields reports what gob reads each field of the stream's struct type id
// into when it reads it into a t: the exported field of t with the field's
// name, found as gob finds it, or nothing.
func (w *gobWalk) goFields(id int32, wt *gobWire, t reflect.Type) []gobGoField {
	key := gobFieldsKey{id, t}
	if fields, ok := w.fields[key]; ok {
		return fields
	}
	fields := make([]gobGoField, len(wt.fields))
	for i, f := range wt.fields {
		sf, ok := t.FieldByName(f.name)
		if !ok || !gobExported(f.name) {
			fields[i].skipped = true
			continue
		}
		fields[i].goType = gobBase(sf.Type)
	}
	if w.fields == nil {
		w.fields = make(map[gobFieldsKey][]gobGoField)
	}
	w.fields[key] = fields
	return fields
}

// iface reads an interface value: the name of its concrete type, empty for
// nil, then that type's definitions and id, a byte count, and the value.
func (w *gobWalk) iface(c gobCtx) error {
	return w.nested(func() error {
		name, err := w.bytes()
		if err != nil {
			return err
		}
		if c.skip {
			// gob reads a type sequence even after an empty name, and then
			// skips the value by its byte count.
			if _, err := w.typeSequence(true); err != nil {
				return err
			}
			_, err := w.bytes()
			return err
		}
		if len(name) == 0 {
			return nil
		}
		if len(name) > gobMaxName {
			return errGob
		}
		id, err := w.typeSequence(true)
		if err != nil {
			return err
		}
		// The byte count, which gob does not use for a value it decodes.
		if _, err := w.uint(); err != nil {
			return err
		}
		var vc gobCtx
		structs, err := w.hasStruct(id)
		if err != nil {
			return err
		}
		if structs {
			t, err := w.concrete(name, id)
			if err != nil {
				return err
			}
			if err := w.compiles(id, t); err != nil {
				return err
			}
			vc.goType = gobBase(t)
		}
		return w.top(id, vc)
	})
}

// elemOf is the context of an array's or a slice's elements.
func (c gobCtx) elemOf(kind gobKind) (gobCtx, error) {
	e := gobCtx{skip: c.skip}
	if c.skip || c.goType == nil {
		return e, nil
	}
	want := reflect.Slice
	if kind == gobArray {
		want = reflect.Array
	}
	if c.goType.Kind() != want {
		return e, errGob
	}
	e.goType = gobBase(c.goType.Elem())
	return e, nil
}

// mapOf is the context of a map's keys and elements.
func (c gobCtx) mapOf() (key, elem gobCtx, err error) {
	key = gobCtx{skip: c.skip}
	elem = key
	if c.skip || c.goType == nil {
		return key, elem, nil
	}
	if c.goType.Kind() != reflect.Map {
		return key, elem, errGob
	}
	key.goType = gobBase(c.goType.Key())
	elem.goType = gobBase(c.goType.Elem())
	return key, elem, nil
}

// gobBase is the type gob decodes into for t: t with its pointers followed,
// or nil for a cycle of pointers, which gob refuses.
func gobBase(t reflect.Type) reflect.Type {

	for remaining5 := 64; remaining5 > 0; remaining5-- {

		if t.Kind() != reflect.Pointer {
			return t
		}
		t = t.Elem()

	}

	return nil
}

// gobExported reports whether gob takes a field of this name to be exported.
func gobExported(name string) bool {
	r, _ := utf8.DecodeRuneInString(name)
	return unicode.IsUpper(r)
}

// hasStruct reports whether a struct is part of the type id, outside the
// values of interfaces in it, and refuses a type made of a type the stream has
// not defined, which gob refuses too when it compiles its decoder for id.
// What it finds is kept on each type [gobWalk.findStructs] looks at, which the
// stream cannot define again.
func (w *gobWalk) hasStruct(id int32) (bool, error) {
	wt := w.types[id]
	if wt == nil {
		if id >= gobIDBool && id <= gobIDInterface {
			return false, nil
		}
		return false, errGob
	}
	if wt.structs == 0 {
		if err := w.findStructs(id); err != nil {
			return false, err
		}
	}
	return wt.structs == 2, nil
}

// findStructs finds out whether a struct is part of the type id, and of each
// type it is made of that has not been found out about, and keeps the answer
// on each, so that each type is looked at once in a stream. It kept the answer
// on id alone, so that a stream whose interface values have the types of one
// chain of slice types in turn had it follow the rest of the chain from each,
// the square of the chain: twenty thousand values in 640 KB took six seconds
// before gob, which refuses them in under twenty milliseconds, was shown them.
//
// It walks the types id is made of as typesOf does, refusing one that is
// neither basic nor defined, but not past a type whose answer is kept. A type
// is a struct, or is made of one, when it is a struct type, when a type it is
// made of has a kept answer of yes, or when a type it is made of is, which it
// works out from the first two back along the element and key types it
// walked; and not otherwise, since everything it is made of was walked or has
// an answer of no.
func (w *gobWalk) findStructs(id int32) error {
	w.mark++
	w.ids = w.ids[:0]
	w.links = w.links[:0]
	w.stack = append(w.stack[:0], id)
	for len(w.stack) > 0 {
		id := w.stack[len(w.stack)-1]
		w.stack = w.stack[:len(w.stack)-1]
		wt := w.types[id]
		if wt.mark == w.mark {
			continue
		}
		wt.mark = w.mark
		w.ids = append(w.ids, id)
		var made [2]int32
		n := 0
		switch wt.kind {
		case gobMap:
			made, n = [2]int32{wt.key, wt.elem}, 2
		case gobArray, gobSlice:
			made[0], n = wt.elem, 1
		case gobStruct, gobEncoded:
			// A struct's fields are not followed, and an encoded type
			// is bytes, made of no other type.
		}
		for _, of := range made[:n] {
			if of >= gobIDBool && of <= gobIDInterface {
				continue
			}
			ot := w.types[of]
			if ot == nil {
				return errGob
			}
			if ot.structs == 0 {
				w.links = append(w.links, gobLink{of: of, in: id})
				w.stack = append(w.stack, of)
			}
		}
	}

	// The answers: yes for a struct type and for a type made of one whose
	// answer is yes already, then for each type made of one answered yes,
	// found by the links sorted by the element or key type, and no for the
	// rest. w.stack, empty after the walk, holds the types answered yes whose
	// links are still to be followed.
	for _, id := range w.ids {
		wt := w.types[id]
		var yes bool
		switch wt.kind {
		case gobStruct:
			yes = true
		case gobMap:
			yes = w.keptYes(wt.key) || w.keptYes(wt.elem)
		case gobArray, gobSlice:
			yes = w.keptYes(wt.elem)
		case gobEncoded:
			// Bytes, made of no other type.
		}
		if yes {
			wt.structs = 2
			w.stack = append(w.stack, id)
		}
	}
	slices.SortFunc(w.links, func(a, b gobLink) int { return cmp.Compare(a.of, b.of) })
	for len(w.stack) > 0 {
		of := w.stack[len(w.stack)-1]
		w.stack = w.stack[:len(w.stack)-1]
		i, _ := slices.BinarySearchFunc(w.links, of, func(l gobLink, of int32) int { return cmp.Compare(l.of, of) })
		for ; i < len(w.links) && w.links[i].of == of; i++ {
			if in := w.types[w.links[i].in]; in.structs == 0 {
				in.structs = 2
				w.stack = append(w.stack, w.links[i].in)
			}
		}
	}
	for _, id := range w.ids {
		if wt := w.types[id]; wt.structs == 0 {
			wt.structs = 1
		}
	}
	return nil
}

// keptYes reports whether the type id has a kept answer of yes: a basic type
// has none.
func (w *gobWalk) keptYes(id int32) bool {
	wt := w.types[id]
	return wt != nil && wt.structs == 2
}

// typesOf collects in w.ids every type the stream defines that the type id is
// made of, outside the values of interfaces in it: id itself, and the element
// and key types of its arrays, slices and maps, but not a struct's fields. It
// refuses a type made of one that is neither basic nor defined.
func (w *gobWalk) typesOf(id int32) error {
	w.mark++
	w.ids = w.ids[:0]
	w.stack = append(w.stack[:0], id)
	for len(w.stack) > 0 {
		id := w.stack[len(w.stack)-1]
		w.stack = w.stack[:len(w.stack)-1]
		if id >= gobIDBool && id <= gobIDInterface {
			continue
		}
		wt := w.types[id]
		if wt == nil {
			return errGob
		}
		if wt.mark == w.mark {
			continue
		}
		wt.mark = w.mark
		w.ids = append(w.ids, id)
		switch wt.kind {
		case gobMap:
			w.stack = append(w.stack, wt.key, wt.elem)
		case gobArray, gobSlice:
			w.stack = append(w.stack, wt.elem)
		case gobStruct, gobEncoded:
			// A struct's fields are not followed, and an encoded type
			// is bytes, made of no other type.
		}
	}
	return nil
}

// compiles counts the pairs of a struct type the stream defines and a Go
// struct that gob compiles decoders for to read a value of the stream's type
// id into a t, adding them to those counted for the stream already, and
// refuses the stream when the count passes gobMaxDecoders.
//
// gob compiles a decoder for a pair of a type the stream defines and a Go type
// it reads that type into. For a struct type and a Go struct it compiles, by
// recursion, the decoder for each field of the stream's struct that it reads,
// which is each field the Go struct has an exported field of that name for
// ([gobWalk.goFields]), paired with that field's Go type. It follows pointers,
// and the element and key types of arrays, slices and maps, pairing each with
// the Go type's. It does not follow a Go interface: it compiles for an
// interface value's type when it reads the value, which is why the walk calls
// this for each interface value it decodes. A pair is counted once for the
// whole stream, though gob, which keys a decoder by the Go type as the program
// names it, compiles the value's own struct once more when a field reads it
// again. gob's own struct types, a fixed few that a stream may name but not
// define, are not counted, and nor are the decoders gob compiles for the
// fields it skips, which it nests no more than 10,000 deep of its own accord.
// The count and that limit of gob's bound how deep gob recurses to compile.
//
// A pair whose type in the stream is not of the Go type's kind is not
// followed: gob refuses it, or, for a Go type that decodes itself, such as a
// time.Time read from an encoded type, reads it without compiling a struct
// decoder. A pair gob refuses for another reason, such as a Go type that
// decodes itself paired with a struct type, is followed and counted, and
// counting it can refuse only a stream gob refuses too.
//
// A stream that defines no struct type gives gob nothing to recurse through,
// so it is not walked.
func (w *gobWalk) compiles(id int32, t reflect.Type) error {
	if w.structTypes == 0 {
		return nil
	}
	w.pairs = append(w.pairs[:0], gobFieldsKey{id, t})
	for len(w.pairs) > 0 {
		p := w.pairs[len(w.pairs)-1]
		w.pairs = w.pairs[:len(w.pairs)-1]
		p.t = gobBase(p.t)
		wt := w.types[p.id]
		if p.t == nil || wt == nil || w.compiled[p] {
			continue
		}
		switch {
		case p.t.Kind() == reflect.Struct && wt.kind == gobStruct:
			if w.decoders == gobMaxDecoders {
				return errGobDecoders
			}
			w.decoders++
			for i, f := range w.goFields(p.id, wt, p.t) {
				// A field's Go type is nil when it is a cycle of pointers,
				// which gob refuses.
				if !f.skipped && f.goType != nil {
					w.pairs = append(w.pairs, gobFieldsKey{wt.fields[i].id, f.goType})
				}
			}
		case p.t.Kind() == reflect.Array && wt.kind == gobArray,
			p.t.Kind() == reflect.Slice && wt.kind == gobSlice:
			w.pairs = append(w.pairs, gobFieldsKey{wt.elem, p.t.Elem()})
		case p.t.Kind() == reflect.Map && wt.kind == gobMap:
			w.pairs = append(w.pairs, gobFieldsKey{wt.key, p.t.Key()}, gobFieldsKey{wt.elem, p.t.Elem()})
		default:
			continue
		}
		if w.compiled == nil {
			w.compiled = make(map[gobFieldsKey]bool)
		}
		w.compiled[p] = true
	}
	return nil
}

// gobConcreteTypes holds, for each name [gobWalk.concrete] has found
// registered with gob, the type registered under it.
//
//nolint:gochecknoglobals // a cache of what gob's own registry holds, which is itself global
var gobConcreteTypes struct {
	sync.RWMutex
	m map[string]reflect.Type
}

// concrete reports the type registered with gob under name, which is what gob
// decodes an interface value of that name into. The stream defines the value's
// type as id, and the walk has just read that far.
//
// gob does not say which type is registered under a name, so this asks it. It
// decodes, into an any, a stream of one interface value of that name, whose
// type is id as this stream defines it but with every struct in it defined
// with no fields, and whose value has the fewest bytes gob reads: a zero or an
// empty string, a slice or map of no elements, a nil interface, a struct with
// no fields, and an array's elements, each of those. gob reads a struct type
// with no fields into any Go struct, and matches the rest of the type against
// the Go type as it does for the stream's own value, so it reads this into the
// registered type when the stream's type matches that type in everything but
// its structs' fields. An array's elements take at least as many bytes in the
// stream as they do here, so a value here longer than what is left of the
// stream is refused before gob is asked.
//
// A name found is kept, since a name is registered once for the life of the
// program; one not found is not, since the names come from the stream.
func (w *gobWalk) concrete(name []byte, id int32) (reflect.Type, error) {
	gobConcreteTypes.RLock()
	t := gobConcreteTypes.m[string(name)]
	gobConcreteTypes.RUnlock()
	if t != nil {
		return t, nil
	}
	probe, err := w.probe(name, id)
	if err != nil {
		return nil, err
	}
	var v any
	if err := gobDecode(probe, &v); err != nil || v == nil {
		return nil, errGobName
	}
	t = reflect.TypeOf(v)
	gobConcreteTypes.Lock()
	if gobConcreteTypes.m == nil {
		gobConcreteTypes.m = make(map[string]reflect.Type)
	}
	gobConcreteTypes.m[string(name)] = t
	gobConcreteTypes.Unlock()
	return t, nil
}

// probe is the stream [gobWalk.concrete] decodes: a message defining each type
// the type id is made of, and one holding an interface value named name with
// a value of type id.
func (w *gobWalk) probe(name []byte, id int32) ([]byte, error) {
	if err := w.typesOf(id); err != nil {
		return nil, err
	}
	var p []byte
	for _, id := range w.ids {
		p = gobAppendMessage(p, w.appendDefinition(nil, id))
	}
	// 8, the interface type, as a gob integer; the zero field number of a
	// value that is not a struct; the name; the type id; the value's byte
	// count; the value.
	value := []byte{0x10, 0x00}
	value = gobAppendUint(value, uint64(len(name)))
	value = append(value, name...)
	value = gobAppendInt(value, int64(id))
	var body []byte
	switch wt := w.types[id]; {
	case wt != nil && wt.kind == gobStruct:
		body = []byte{0x00} // a struct's terminator
	default:
		var err error
		if body, err = w.appendLeast([]byte{0x00}, id, w.remaining(), 0); err != nil {
			return nil, err
		}
	}
	if uint64(len(body)) > w.remaining() {
		return nil, errGob
	}
	value = gobAppendUint(value, uint64(len(body)))
	value = append(value, body...)
	return gobAppendMessage(p, value), nil
}

// appendDefinition appends the definition of the type id for the probe: its
// id negated, and a wireType of its kind, with a struct given no fields.
func (w *gobWalk) appendDefinition(b []byte, id int32) []byte {
	wt := w.types[id]
	b = gobAppendInt(b, -int64(id))
	// Each field is written as its number less the number of the field
	// before, starting from -1, and each struct ends with a zero; the
	// CommonType, each type's first field, is left out.
	switch wt.kind {
	case gobArray: // ArrayT, the wireType's field 0: Elem (1) and Len (2)
		b = append(b, 1, 2)
		b = gobAppendInt(b, int64(wt.elem))
		if wt.length != 0 {
			b = append(b, 1)
			b = gobAppendInt(b, wt.length)
		}
		b = append(b, 0)
	case gobSlice: // SliceT, field 1: Elem (1)
		b = append(b, 2, 2)
		b = gobAppendInt(b, int64(wt.elem))
		b = append(b, 0)
	case gobStruct: // StructT, field 2, with no Field
		b = append(b, 3, 0)
	case gobMap: // MapT, field 3: Key (1) and Elem (2)
		b = append(b, 4, 2)
		b = gobAppendInt(b, int64(wt.key))
		b = append(b, 1)
		b = gobAppendInt(b, int64(wt.elem))
		b = append(b, 0)
	case gobEncoded: // GobEncoderT, BinaryMarshalerT or TextMarshalerT, fields 4 to 6
		b = append(b, wt.method+1, 0)
	}
	return append(b, 0) // the wireType's terminator
}

// appendLeast appends the value of type id with the fewest bytes gob reads,
// for the probe, and refuses one longer than limit or nested past
// gobMaxDepth. Only an array's value is more than a byte or two.
func (w *gobWalk) appendLeast(b []byte, id int32, limit uint64, depth int) ([]byte, error) {
	if uint64(len(b)) > limit {
		return nil, errGob
	}
	if id == gobIDComplex {
		return append(b, 0, 0), nil
	}
	wt := w.types[id]
	if wt == nil || wt.kind != gobArray {
		// A basic value, a nil interface, an empty string, byte slice,
		// encoded value, slice or map, or a struct with no fields.
		return append(b, 0), nil
	}
	if depth == gobMaxDepth {
		return nil, errGobDepth
	}
	if wt.length < 0 || uint64(wt.length) > limit {
		return nil, errGob
	}
	b = gobAppendUint(b, uint64(wt.length))

	for remaining6 := wt.length; remaining6 > 0; remaining6-- {

		var err error
		if b, err = w.appendLeast(b, wt.elem, limit, depth+1); err != nil {
			return nil, err
		}

	}

	return b, nil
}

// gobAppendMessage appends body as a message: its length, then body.
func gobAppendMessage(b, body []byte) []byte {
	b = gobAppendUint(b, uint64(len(body)))
	return append(b, body...)
}

// gobAppendInt appends x as gob writes a signed integer.
func gobAppendInt(b []byte, x int64) []byte {
	if x < 0 {
		return gobAppendUint(b, uint64(^x)<<1|1) //nolint:gosec // G115: ^x is not negative when x is
	}
	return gobAppendUint(b, uint64(x)<<1)
}

// gobAppendUint appends x as gob writes an unsigned integer.
func gobAppendUint(b []byte, x uint64) []byte {
	if x < 0x80 {
		return append(b, byte(x))
	}
	n := 0
	for y := x; y > 0; y >>= 8 {
		n++
	}
	b = append(b, byte((0x100-n)&0xff))
	for i := n - 1; i >= 0; i-- {
		b = append(b, byte((x>>(8*i))&0xff))
	}
	return b
}
