package driverutil_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/internal/driverutil"
)

// undefended is a value with the methods this repository relied on before it
// learnt what they answer: a String and a GoString, and nothing else.
//
// It is here so that the mechanism the defence exists for is decided rather
// than described. If package fmt ever consulted a Stringer for every verb, the
// case below that expects this type to leak would fail and the defence would be
// the thing to reconsider.
type undefended struct{ Secret string }

// String is the five verbs' answer.
func (u undefended) String() string { return "undefended{Secret: " + driverutil.RedactedText + "}" }

// GoString is the sixth's.
func (u undefended) GoString() string { return u.String() }

// formatted is the same value with the method that answers the rest, which is
// how a driver's store and a driver's configuration are built.
type formatted struct{ Secret string }

// Format is the whole of the defence, and it is what this file decides.
func (f formatted) Format(state fmt.State, verb rune) {
	driverutil.FormatRedacted(state, verb, "formatted{Secret: "+driverutil.RedactedText+"}")
}

// MarshalJSON is the same answer for the encoder, which consults no printing
// method at all.
func (f formatted) MarshalJSON() ([]byte, error) {
	return driverutil.RedactedJSON("formatted{Secret: " + driverutil.RedactedText + "}")
}

// everyVerb is every verb package fmt takes an operand for, each on its own,
// with the plus flag and with the hash flag.
//
// It is the same set the driver report printing check drives, written out here so
// that the toolkit and the helper the drivers call are decided in the same
// terms. %p is in it because this type is printed both by value and behind a
// pointer, and the two answer it differently.
func everyVerb() []string {
	verbs := []rune{'v', 'b', 'c', 'd', 'o', 'O', 'q', 'x', 'X', 'U', 'e', 'E', 'f', 'F', 'g', 'G', 's', 't', 'T', 'p'}
	out := make([]string, 0, 3*len(verbs))
	for _, verb := range verbs {
		out = append(out, "%"+string(verb), "%+"+string(verb), "%#"+string(verb))
	}
	return out
}

// TestAValueWithAFormatMethodPrintsNoSecretUnderAnyVerb is the decision the
// credential rule rests on, and the one String and GoString could not make.
//
// Package fmt asks a Stringer for five verbs and a GoStringer for one, and
// answers every other verb by printing the value the verb did not suit, which
// restarts the walk with no method consulted. So a type defended by those two
// alone printed its fields under every verb outside the six, and the fixture
// that has only those two is driven here beside the one that has the method, so
// that what the method buys is measured against what it replaced rather than
// asserted.
//
// One exception is stated rather than hidden: %p of a value that is not a
// pointer is answered from an address the value does not have, which is package
// fmt's own error path and consults no method either. A pointer to the same
// value has one, so the same type printed the way a caller holds a store is
// decided under every verb there is.
func TestAValueWithAFormatMethodPrintsNoSecretUnderAnyVerb(t *testing.T) {
	t.Parallel()

	const secret = "correct-horse-battery-staple"
	value := formatted{Secret: secret}
	leaked := 0
	for _, verb := range everyVerb() {
		if verb == "%p" || verb == "%+p" || verb == "%#p" {
			// The residual. A pointer answers it and a value cannot, and the
			// driver report check that drives this set against a driver's values
			// draws the same line.
			continue
		}
		// The renderings are described and never quoted, here and everywhere
		// below. Each of these failures fires exactly when the rendering
		// carries the credential, so quoting it writes the credential into a
		// test log, and a test log is read by more people than a production
		// log. The verb, how the value was held and the rendering's length are
		// what a reader needs, because the credential is the constant above
		// and reproducing the rendering is one line.
		if got := fmt.Sprintf(verb, value); strings.Contains(got, secret) {
			t.Errorf("%s of a value with a Format method carries the secret, in a rendering of %d bytes that is not printed here", verb, len(got))
		}
		if got := fmt.Sprintf(verb, &value); strings.Contains(got, secret) {
			t.Errorf("%s of a pointer to a value with a Format method carries the secret, in a rendering of %d bytes that is not printed here", verb, len(got))
		}
		if strings.Contains(fmt.Sprintf(verb, undefended{Secret: secret}), secret) {
			leaked++
		}
	}
	for _, verb := range []string{"%p", "%+p", "%#p"} {
		if got := fmt.Sprintf(verb, &value); strings.Contains(got, secret) {
			t.Errorf("%s of a pointer carries the secret, in a rendering of %d bytes that is not printed here", verb, len(got))
		}
	}
	if leaked == 0 {
		t.Error("a value with a String and a GoString and nothing else printed the secret under no verb, so this file decides nothing about what the Format method is for")
	}
}

// TestTheVerbsPackageFmtAlreadyAnsweredPrintWhatTheyPrintedBefore decides that
// adding the method changed nothing a reader had already seen.
//
// The six verbs package fmt answers from String and GoString were right before
// this helper existed, and a redaction that also rewrote them would have made
// every golden file and every log line disagree with the one before it for no
// reason.
func TestTheVerbsPackageFmtAlreadyAnsweredPrintWhatTheyPrintedBefore(t *testing.T) {
	t.Parallel()

	const text = "driver.Store{client: owned}"
	for _, c := range []struct{ verb, want string }{
		{"%v", text},
		{"%+v", text},
		{"%#v", text},
		{"%s", text},
		{"%q", `"` + text + `"`},
		{"%x", fmt.Sprintf("%x", text)},
		{"%X", fmt.Sprintf("%X", text)},
		// A width and a precision are parsed by package fmt and handed to the
		// method, so a method that ignored them would silently drop what a
		// caller asked for.
		{"%30s", fmt.Sprintf("%30s", text)},
		{"%-30s|", fmt.Sprintf("%-30s|", text)},
		{"%.6v", text[:6]},
	} {
		if got := fmt.Sprintf(c.verb, describing{text: text}); got != c.want {
			t.Errorf("%s = %q, want %q", c.verb, got, c.want)
		}
	}
}

// TestAVerbThatDoesNotSuitStaysVisiblyWrong decides the other half of the same
// judgement.
//
// Package fmt reports a verb that did not suit by naming it, and a method that
// answered every verb with the same text would take that report away and leave
// a wrong format string reading as a right one. What the method changes is what
// follows the report, which is the description rather than the walk.
func TestAVerbThatDoesNotSuitStaysVisiblyWrong(t *testing.T) {
	t.Parallel()

	got := fmt.Sprintf("%d", describing{text: "driver.Store{}"})
	if !strings.HasPrefix(got, "%!d(") {
		t.Errorf("%%d = %q, and a verb that does not suit no longer says so", got)
	}
	if !strings.Contains(got, "driver.Store{}") {
		t.Errorf("%%d = %q, and the report says nothing about what was printed", got)
	}
}

// TestTheEncoderIsAnsweredToo decides the way out of a program that no verb
// reaches: a configuration dumped as JSON at startup.
func TestTheEncoderIsAnsweredToo(t *testing.T) {
	t.Parallel()

	const secret = "correct-horse-battery-staple"
	encoded, err := json.Marshal(formatted{Secret: secret})
	if err != nil {
		t.Fatalf("marshalling a value with a MarshalJSON method: %v", err)
	}
	if strings.Contains(string(encoded), secret) {
		t.Errorf("the encoded value carries the secret, in %d bytes of JSON that are not printed here", len(encoded))
	}
	if !strings.Contains(string(encoded), driverutil.RedactedText) {
		// The encoding is not quoted here either. An encoding with no marker
		// where the secret was is an encoding that wrote the secret instead,
		// so this fires in the same case the search above does.
		t.Errorf("the encoded value of %d bytes has no marker where the secret was", len(encoded))
	}
}

// describing is a value whose whole description is given, so that a test can
// compare what a verb printed with what package fmt would have printed for the
// text itself.
type describing struct{ text string }

// Format hands the text through, which is what a driver's Format does with its
// rendering.
func (d describing) Format(state fmt.State, verb rune) {
	driverutil.FormatRedacted(state, verb, d.text)
}

// TestResidualPathsPackageFmtWalksWithNoMethod pins what a Format method cannot
// close, so that the clause the driver report prints as undecided is backed
// by something that runs.
//
// Package fmt settles three things before it looks for a method, and on each of
// them it reports the operand and restarts the walk with method dispatch off:
// %p of an operand that has no address, %w of an operand that is not an error,
// and a value it reached through somebody else's unexported field. A type
// cannot defend any of the three, and the value below proves it rather than
// being said to.
//
// It is written as an expectation of a leak rather than of safety on purpose.
// If a later version of package fmt consulted a method on one of these paths,
// this fails, and the clause the reports carry is what has to change.
//
// The wrapping verb is built at run time here because go vet refuses it in a
// literal format string outside Errorf, which is the mitigation worth knowing:
// a program that writes it by hand is told, and the residual is reachable only
// through a format string vet cannot read.
func TestResidualPathsPackageFmtWalksWithNoMethod(t *testing.T) {
	t.Parallel()

	const secret = "correct-horse-battery-staple"
	wrapping := "%" + "w"
	value := formatted{Secret: secret}
	for _, c := range []struct {
		name string
		got  string
	}{
		{"PointerVerbOnAValueWithNoAddress", fmt.Sprintf("%p", value)},
		{"WrappingVerbOnSomethingThatIsNotAnError", fmt.Sprintf(wrapping, value)},
		{"WrappingVerbOnAPointerToIt", fmt.Sprintf(wrapping, &value)},
		{"ThroughSomebodyElsesUnexportedField", fmt.Sprintf("%v", struct{ hidden any }{hidden: value})},
	} {
		if !strings.Contains(c.got, secret) {
			// This one quotes the rendering, and it is the exception that
			// proves the rule: it fires only when the rendering does not
			// contain the credential, which is the case where quoting it
			// discloses nothing, and what the rendering says instead is the
			// whole of what a reader needs.
			t.Errorf("%s no longer reaches the fields: %s; a method is consulted on a path the report calls undecided, and the report is what has to change", c.name, c.got)
		}
	}
}
