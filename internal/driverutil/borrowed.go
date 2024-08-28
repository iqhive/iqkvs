package driverutil

import (
	"reflect"
	"slices"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// RefuseUnreadFields refuses every configuration field a store over a borrowed
// client does not read.
//
// the portable API contract item 7 gives New a client the caller already dialled, so every
// field that describes how to dial reaches nothing. A field that reaches
// nothing is worse than a field that does not exist: an operator who sets a
// private certificate authority on a borrowed client believes a private
// authority is in force, and the belief survives every test that only checks
// the connection works.
//
// What is passed is the list of fields the store still reads, and everything
// else is refused. That is the whole point of the shape. A hand-written list of
// the fields to refuse is a list somebody has to remember to add to, and a
// field added to a configuration years later is a field nobody remembers; a
// list of what is read leaves a new field refused by default, so the person who
// adds one has to say in the list that it is read before it does anything.
//
// A field naming a struct is walked rather than compared as a whole, so that
// the refusal names TLS.RootCAFile rather than TLS and an operator reads which
// of their settings was ignored. Naming the struct in the list accepts all of
// it, which is what a driver that really does read the whole of it says.
//
// Unexported fields are skipped: reflection cannot read them and a driver's own
// state is not part of the configuration a caller supplied.
func RefuseUnreadFields(driver string, cfg any, read []string) error {
	v := reflect.ValueOf(cfg)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return nil
	}
	return refuseUnread(driver, v, "", read)
}

// refuseUnread walks one struct, naming a nested field by its path.
func refuseUnread(driver string, v reflect.Value, prefix string, read []string) error {
	t := v.Type()
	for i := range t.NumField() {
		f := t.Field(i)
		if f.PkgPath != "" {
			continue
		}
		path := prefix + f.Name
		if slices.Contains(read, path) {
			continue
		}
		field := v.Field(i)
		if field.Kind() == reflect.Struct && hasExportedField(f.Type) {
			if err := refuseUnread(driver, field, path+".", read); err != nil {
				return err
			}
			continue
		}
		if !fieldIsSet(field) {
			continue
		}
		return InvalidConfig(driver, path,
			"describes how to dial, and New borrows a client that has already been dialled; set it on the client instead")
	}
	return nil
}

// hasExportedField reports whether a struct type has anything a walk could
// name.
//
// A struct with nothing exported is compared as a whole instead, because a
// refusal naming a field a caller cannot set would tell them nothing they could
// act on.
func hasExportedField(t reflect.Type) bool {
	fieldType := t

	for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex <

		// fieldIsSet reports whether a caller put something in a field.
		//
		// Length rather than zeroness for the three kinds that have one, so that a
		// caller who wrote an empty slice to say "nothing" is not told they configured
		// a dial. An array is compared as a whole, because an array of zeroes has a
		// length and is still nothing.
		fieldCount; fieldIndex++ {
		f := fieldType.Field(fieldIndex)

		if f.PkgPath == "" {
			return true
		}

	}

	return false
}

func fieldIsSet(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Slice, reflect.Map, reflect.String:
		return v.Len() > 0
	default:
		return !v.IsZero()
	}
}

// KeepConfig returns the configuration in the form a store must hold it in,
// which is behind a pointer.
//
// It is not a convenience and the pointer is not an optimisation. Package fmt
// walks a struct it is given by reflection, and it refuses to call String,
// GoString, Format or LogValue on anything it reached through an unexported
// field, because such a value cannot be turned back into an interface. So a
// store holding its configuration by value prints every character of that
// configuration, credentials included, the moment somebody writes %v of the
// store, and no method on the configuration and no method on the credential's
// own type can stop it. What fmt does print for a pointer it reaches below the
// top level is the address, so there is nothing behind this field to render.
//
// It is half of the rule rather than the whole of it. One path through fmt
// follows a pointer anyway, and [RenderStore] is the other half, which says
// which path and why a store also has to answer for itself, through a Format
// method rather than through String alone.
//
// The copy is this package's own, so a caller who keeps mutating the Config
// they passed changes nothing the store reads.
func KeepConfig[T any](cfg T) *T { return goutil.New(cfg) }

// RenderStore renders a store for a printer.
//
// It is the second half of what keeps a credential out of a log, and it is only
// the second half. Holding the configuration behind a pointer stops every verb
// that walks a struct, but package fmt has a path that walks one anyway: a verb
// that means nothing for a pointer is reported by printing the value the verb
// did not suit, and that printing starts again from the top, where a pointer is
// followed rather than shown as an address. A store that answers for itself is
// never reached that way, and what a store has to answer with is a Format
// method: package fmt consults a Stringer for %v, %s, %q, %x and %X and a
// GoStringer for %#v, and the report above is what it does for the rest, so a
// store defended by String and GoString alone was undefended under every other
// verb. [FormatRedacted] is what a driver's Format method calls.
//
// What it prints is the configuration and who owns the client, because those
// are what somebody printing a store wants to know. The configuration text is
// the driver's own Config.String, so a driver that redacts something extra in
// its rendering redacts it here too.
func RenderStore(driver, config string, own Ownership) string {
	return driver + ".Store{" + config + ", client: " + own.String() + "}"
}
