package aead

import (
	"fmt"
	"log/slog"
	"strconv"

	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The printing rules for everything in this package that touches a key.
//
// A value here holds key material and key identifiers, and package fmt walks
// whatever it is given: a String method answers six verbs and the rest read the
// fields directly, so a type that redacts through String alone is printed in
// full by %#v, by the standard log handlers and by both JSON encoders. The
// printing surface therefore includes Format for every verb, GoString for the
// hash flag, String for
// the text, LogValue for the handlers and MarshalJSON for the encoders.
//
// The identifier is redacted as well as the material. It is not a secret, and
// it names which of an organisation's keys is in use, which is a thing an
// attacker reads a log to learn. A caller who needs it has it: they built the
// keyring.

// String describes a key without its material.
func (k Key) String() string { return "iqkvs.aead.Key{ID: [redacted], Material: [redacted]}" }

// GoString describes a key without its material.
func (k Key) GoString() string { return k.String() }

// Format renders a key under every verb without its material.
func (k Key) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, k.String()) }

// MarshalJSON renders a key without its material.
func (k Key) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(k.String()) }

// LogValue renders a key without its material.
func (k Key) LogValue() slog.Value { return slog.StringValue(k.String()) }

// String describes a keyring by how many keys it holds.
func (r Keyring) String() string {
	return "iqkvs.aead.Keyring{Primary: [redacted], Previous: " +
		strconv.Itoa(len(r.Previous)) + " key(s), all redacted}"
}

// GoString describes a keyring without its keys.
func (r Keyring) GoString() string { return r.String() }

// Format renders a keyring under every verb without its keys.
func (r Keyring) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, r.String()) }

// MarshalJSON renders a keyring without its keys.
func (r Keyring) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(r.String()) }

// LogValue renders a keyring without its keys.
func (r Keyring) LogValue() slog.Value { return slog.StringValue(r.String()) }

// String describes a transform by its cipher.
func (t transform) String() string { return "iqkvs.aead." + t.name + "{keys: [redacted]}" }

// GoString describes a transform without its keys.
func (t transform) GoString() string { return t.String() }

// Format renders a transform under every verb without its keys.
func (t transform) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, t.String()) }

// MarshalJSON renders a transform without its keys.
func (t transform) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(t.String()) }

// LogValue renders a transform without its keys.
func (t transform) LogValue() slog.Value { return slog.StringValue(t.String()) }
