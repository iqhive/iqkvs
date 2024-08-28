package driverutil

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/stringutil"
)

// RedactedText stands in for a secret that is set.
//
// It matches what [github.com/iqhive/iqkvs/dsn.Redact] leaves in a connection
// string, so that a startup log which prints both a rendered configuration and
// a connection string reads the same way in both.
const RedactedText = "***"

// maxRenderDepth bounds how far the renderer follows nested structures. A
// configuration is a handful of fields deep, and a bound is what keeps a
// pointer that refers back to itself from rendering for ever.
const maxRenderDepth = 4

// Render renders a driver's configuration for a startup log, with no secret in
// the result.
//
// It is what a driver's Config.String method returns, and the driver contract requires
// that method of every remote driver. Package dsn cannot serve it: dsn.Redact
// searches a connection string for the one place a password can be and
// replaces it, which is the right treatment of text that has already been
// written, while a configuration is a struct whose fields are known before
// anything is written at all.
//
// So this does not search for secrets and remove them. It decides, field by
// field, whether a value may be printed, and prints nothing it has not
// classified. A field is a secret when the struct tag this repository already
// requires says so, with dsn:"...,secret" or dsn:"@password", and the tag is
// what a driver should rely on. A field whose name reads like a credential and
// whose type carries text is treated as a secret as well, which is a second
// net under a driver that forgot the tag rather than a substitute for it.
//
// Some kinds are described rather than printed, whatever their name says. A
// byte slice prints how many bytes are in it, because key material is held as
// bytes. A map prints how many entries it has, because a map is where
// per-request headers and authentication parameters end up. A value behind an
// interface prints its dynamic type, because nothing has classified what is in
// it. A nested struct is walked field by field rather than asked for its own
// String, for that last reason: the method belongs to somebody else, and what
// it prints is not this function's decision.
func Render(cfg any) string {
	v := reflect.ValueOf(cfg)
	if !v.IsValid() {
		return "nil"
	}
	// The bound is on the chain of pointers rather than on the nesting of
	// structs, because a pointer type may name itself and following such a
	// chain is exactly what a bound exists to stop. A chain longer than the
	// bound falls through to the type name below, which says what was passed
	// without printing a value nothing has classified.
	for range maxRenderDepth + 1 {
		if v.Kind() != reflect.Pointer {
			break
		}
		if v.IsNil() {
			return v.Type().String() + "(nil)"
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		// Naming the type says what was passed without printing a value that
		// no field tag has classified.
		return v.Type().String()
	}

	var b strings.Builder
	b.WriteString(v.Type().String())
	b.WriteByte('{')
	renderFields(&b, v, 0)
	b.WriteByte('}')
	return b.String()
}

// renderFields writes the exported fields of a struct, in declaration order.
//
// Unexported fields are skipped rather than described, because reflection
// cannot read them and a driver's own state is not part of the configuration a
// caller supplied.
func renderFields(b *strings.Builder, v reflect.Value, depth int) {
	t := v.Type()
	first := true
	for i := range t.NumField() {
		f := t.Field(i)
		if f.PkgPath != "" {
			continue
		}
		if !first {
			b.WriteString(", ")
		}
		first = false
		b.WriteString(f.Name)
		b.WriteString(": ")
		renderValue(b, v.Field(i), isSecret(f), depth+1)
	}
}

// renderValue writes one value, printing a marker in place of a secret.
func renderValue(b *strings.Builder, v reflect.Value, secret bool, depth int) {
	if !v.IsValid() {
		b.WriteString("nil")
		return
	}
	if depth > maxRenderDepth {
		// A pointer that follows another pointer makes a chain the struct
		// nesting bound never sees, because no step of it is a struct.
		b.WriteString("...")
		return
	}
	if secret {
		// An empty secret is rendered as empty rather than as a marker,
		// because "no password is configured" is a fact an operator reading a
		// startup log needs and is not itself a secret.
		switch {
		case isEmptyValue(v):
			b.WriteString(`""`)
		default:
			b.WriteString(RedactedText)
		}
		return
	}

	switch v.Kind() {
	case reflect.Bool:
		b.WriteString(strconv.FormatBool(v.Bool()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if s, ok := stringerText(v); ok {
			b.WriteString(s)
			return
		}
		b.WriteString(strconv.FormatInt(v.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if s, ok := stringerText(v); ok {
			b.WriteString(s)
			return
		}
		b.WriteString(strconv.FormatUint(v.Uint(), 10))
	case reflect.Float32, reflect.Float64:
		b.WriteString(strconv.FormatFloat(v.Float(), 'g', -1, 64))
	case reflect.String:
		b.WriteString(strconv.Quote(v.String()))
	case reflect.Slice, reflect.Array:
		renderList(b, v, depth)
	case reflect.Map:
		b.WriteString("<")
		b.WriteString(strconv.Itoa(v.Len()))
		b.WriteString(" entries>")
	case reflect.Struct:
		renderStruct(b, v, depth)
	case reflect.Pointer:
		if v.IsNil() {
			b.WriteString("nil")
			return
		}
		renderValue(b, v.Elem(), false, depth+1)
	case reflect.Interface:
		if v.IsNil() {
			b.WriteString("nil")
			return
		}
		b.WriteString("<")
		b.WriteString(v.Elem().Type().String())
		b.WriteString(">")
	default:
		// Functions, channels and anything else a configuration carries for
		// the driver's own use: the type says what it is and the value says
		// nothing a reader can act on.
		b.WriteString("<")
		b.WriteString(v.Type().String())
		b.WriteString(">")
	}
}

// renderStruct writes a nested struct, stopping at the depth bound.
func renderStruct(b *strings.Builder, v reflect.Value, depth int) {
	if depth >= maxRenderDepth {
		b.WriteString("{...}")
		return
	}
	b.WriteByte('{')
	renderFields(b, v, depth)
	b.WriteByte('}')
}

// renderList writes a slice or an array, and writes a byte slice as its length
// alone, because bytes in a configuration are key material or a payload and
// neither belongs in a log.
func renderList(b *strings.Builder, v reflect.Value, depth int) {
	if v.Type().Elem().Kind() == reflect.Uint8 {
		b.WriteString("<")
		b.WriteString(strconv.Itoa(v.Len()))
		b.WriteString(" bytes>")
		return
	}
	if v.Kind() == reflect.Slice && v.IsNil() {
		b.WriteString("nil")
		return
	}
	b.WriteByte('[')
	for i := range v.Len() {
		if i > 0 {
			b.WriteByte(' ')
		}
		renderValue(b, v.Index(i), false, depth+1)
	}
	b.WriteByte(']')
}

// stringerText asks a named scalar type to describe itself, which is how a
// duration reads as a duration and an enumeration reads as its name.
//
// It survives an implementation that panics, because a configuration is
// rendered in a startup log and a panic there loses the program rather than
// one field.
func stringerText(v reflect.Value) (text string, ok bool) {
	if !v.CanInterface() || !v.Type().Implements(reflect.TypeFor[fmt.Stringer]()) {
		return "", false
	}
	s, ok := v.Interface().(fmt.Stringer)
	if !ok {
		return "", false
	}
	defer func() {
		if r := recover(); r != nil {
			text, ok = "<String panicked>", true
		}
	}()
	return s.String(), true
}

// isEmptyValue reports whether a secret is unset, for the three shapes a
// secret has: text, bytes, and a pointer to either.
//
// The walk is bounded for the reason [Render]'s is, and the bound is its own
// rather than one it inherits: a field the tag marks as a secret is classified
// without its type being looked at, so [carriesText]'s bound never runs for it
// and this is the first walk such a field reaches. A chain longer than the
// bound is reported as set, which is what it is, because every step of a chain
// that long was a pointer that was not nil.
func isEmptyValue(v reflect.Value) bool {
	for range maxRenderDepth + 1 {
		switch v.Kind() {
		case reflect.String, reflect.Slice, reflect.Array, reflect.Map:
			return v.Len() == 0
		case reflect.Pointer, reflect.Interface:
			if v.IsNil() {
				return true
			}
			v = v.Elem()
		default:
			return v.IsZero()
		}
	}
	return false
}

// isSecret decides whether a field's value must never be printed.
func isSecret(f reflect.StructField) bool {
	if taggedSecret(f) {
		return true
	}
	return carriesText(f.Type) && looksLikeSecretName(f.Name)
}

// taggedSecret reads the tag convention the repository already requires of
// every driver's configuration, which dev/tools/cmd/dsngen reads to generate
// the connection-string parser and the grammar.
func taggedSecret(f reflect.StructField) bool {
	tag, ok := f.Tag.Lookup("dsn")
	if !ok {
		return false
	}
	name, opts, _ := strings.Cut(tag, ",")
	if strings.TrimSpace(name) == "@password" {
		return true
	}

	advance, finish := sequtil.Pull(stringutil.
		SplitSeq(opts, ","))
	defer finish()
	for {
		opt, available := advance()
		if !available {
			break
		}

		if key, _, _ := strings.Cut(opt, "="); strings.TrimSpace(key) == "secret" {
			return true
		}

	}
	finish()

	return false
}

// carriesText reports whether a field's type can hold a credential as text.
//
// The name test is confined to these types so that a field called TokenBudget
// still prints the number in it, and so that the second net costs nothing on a
// field that could not hold a secret in the first place.
func carriesText(t reflect.Type) bool {
	// The loop is bounded for the reason [Render]'s is: a pointer type that
	// names itself would exhaust the stack here, and a stack overflow is fatal
	// where a panic is recoverable. It bounds this walk alone. A field the tag
	// marks as a secret never reaches [isSecret]'s second net, so this loop
	// does not stand between such a field and the walks that follow, which
	// carry bounds of their own.
	for range maxRenderDepth + 1 {
		switch t.Kind() {
		case reflect.String:
			return true
		case reflect.Slice, reflect.Array:
			return t.Elem().Kind() == reflect.Uint8
		case reflect.Pointer:
			t = t.Elem()
		default:
			return false
		}
	}
	return false
}

// redactedSetting hides a backend setting whose name reads like a credential.
//
// It is applied where a probe collects the backend's answers, so that the
// report carries no credential in the first place rather than hiding one when
// it is printed. A report is passed to a logger, to fmt and to a person, and
// each of those is a way out of the program.
func redactedSetting(name, value string) string {
	if value == "" || !looksLikeSecretSetting(name) {
		return value
	}
	return RedactedText
}

// looksLikeSecretSetting reports whether a backend setting's name reads like a
// credential.
//
// It is broader than the test applied to a Go field, because the name here is
// the backend's: Redis spells its password requirepass and its replication
// credential masterauth, and neither contains a word from the shorter list. A
// setting whose name merely mentions authentication is redacted with them, and
// an operator loses a value that was not a credential. That is the direction to
// err in, because the other direction prints a password.
//
// It is not broader still for the reason the shorter list gives: "key" appears
// in notify-keyspace-events, which is a setting the probe exists to read.
func looksLikeSecretSetting(name string) bool {
	if looksLikeSecretName(name) {
		return true
	}
	lower := strings.ToLower(name)
	for _, word := range []string{"pass", "auth"} {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

// looksLikeSecretName reports whether a field's name reads like a credential.
func looksLikeSecretName(name string) bool {
	lower := strings.ToLower(name)
	for _, word := range secretNameWords() {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

// secretNameWords are the fragments the second net matches.
//
// It is a function rather than a package-level table because this repository
// keeps no package-level state, and the list is deliberately short: every word
// on it appears in no field name that is not a credential. "key" is the word
// that is missing and cannot be added, because a key prefix and a key limit
// are ordinary configuration on a key-value store, which is why the tag rather
// than this is what a driver relies on.
func secretNameWords() []string {
	return []string{"password", "passwd", "secret", "token", "credential", "apikey", "authkey"}
}
