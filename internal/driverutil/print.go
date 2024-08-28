package driverutil

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// FormatRedacted writes a redacted description under whatever verb a printer
// asked for.
//
// It is what a driver's Format method calls, and Format is the method that
// keeps a credential out of a log. String and GoString do not, and the reason
// is which verbs package fmt consults them for. A Stringer is asked for %v, %s,
// %q, %x and %X, and a GoStringer for %#v, and no other verb reaches either. A
// verb that means nothing for the value is reported instead by printing the
// value beside the verb that did not suit it, and that report restarts the walk
// with every method turned off, so it reaches the fields a method would have
// hidden. A store printed with %c, a configuration printed with %d and every
// other verb in that position printed the credential in full.
//
// A Formatter is consulted before either of the other two and for every verb,
// so one method on a type is the whole of what the other two were part of.
// Whether the verb suits is then this function's decision rather than package
// fmt's, and it keeps fmt's answer: the verbs fmt would have answered from a
// Stringer or a GoStringer print the description as those printed it, and every
// other verb prints fmt's own report of a verb that did not suit, with the
// description where the walk used to be. A wrong verb stays visibly wrong and
// carries no secret.
//
// Three verbs never arrive here and two of them cannot be served. Package fmt
// answers %T from the type before it consults any method at all, which is safe
// because a type name is not a secret. It answers %p from the address, also
// first, which is safe for a pointer and is the report-and-walk path above for a
// value that has no address. And it rejects %w for an operand that is not an
// error before it looks for a Formatter, which takes that same path for any
// operand at all. Those last two are residuals a method cannot close, and they
// are the same residual as a value reached through somebody else's unexported
// field: what they have in common is that package fmt has stopped asking. What
// stands between a program and the %w one is go vet, which refuses that verb in
// a literal format string outside Errorf.
//
// [RedactedJSON] is the way out of a program that no verb reaches at all.
func FormatRedacted(f fmt.State, verb rune, text string) {
	switch verb {
	case 'v', 's', 'q', 'x', 'X':
		// Formatting the description as text under the design the
		// printer parsed is what leaves these five printing what they printed
		// before any type here had a Format method. %v is served as %s because
		// package fmt prints a GoStringer's answer unadorned, and the hash flag
		// means nothing to %s.
		wanted := verb
		if wanted == 'v' {
			wanted = 's'
		}
		fmt.Fprintf(f, design(f, wanted), text)
	default:
		fmt.Fprintf(f, "%%!%c(%s)", verb, text)
	}
}

// design rebuilds the format design the printer parsed, so that a
// width, a precision and the flags a caller wrote survive being served by a
// method rather than by package fmt.
func design(f fmt.State, verb rune) string {
	var b strings.Builder
	b.WriteByte('%')
	for _, flag := range []rune{'+', '-', '#', ' ', '0'} {
		if f.Flag(int(flag)) {
			b.WriteRune(flag)
		}
	}
	if width, ok := f.Width(); ok {
		b.WriteString(strconv.Itoa(width))
	}
	if precision, ok := f.Precision(); ok {
		b.WriteByte('.')
		b.WriteString(strconv.Itoa(precision))
	}
	b.WriteRune(verb)
	return b.String()
}

// RedactedJSON encodes a redacted description as a JSON string, which is what a
// driver's MarshalJSON returns.
//
// A configuration dumped as JSON at startup is a log line like any other, and
// package encoding/json consults none of the printing methods: it walks the
// exported fields and writes the password as a string and key material as
// base64. So the type answers for itself here as well, and it answers with the
// same text every other way out of the program carries.
//
// What this costs is a JSON round trip through the same type, because what it
// writes is a description rather than an object. Nothing is lost by that: a
// configuration is written down as a connection string rather than as JSON, and
// ApplyDSN is what reads one back, credential included.
func RedactedJSON(text string) ([]byte, error) {
	encoded, err := json.Marshal(text)
	if err != nil {
		// A Go string is always encodable, so this cannot be reached; it is
		// here because discarding an error silently is how one that can be
		// reached later goes unnoticed.
		return nil, fmt.Errorf("encoding a redacted description: %w", err)
	}
	return encoded, nil
}
