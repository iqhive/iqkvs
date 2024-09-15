package kvtest

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// printingVerbs are the formatting verbs the check drives.
//
// Every verb package fmt defines for an operand is here except %p, each on its
// own, with the plus flag and with the hash flag. The list it replaced held
// five, and the five were the ones package fmt consults a method for: a
// Stringer answers %v, %s, %q, %x and %X, and a GoStringer answers %#v. Every
// other verb is answered by reporting the value the verb did not suit, and that
// report restarts the walk with every method turned off, so it reaches the
// fields a method would have hidden. A store that had learnt to describe itself
// therefore passed all five and still printed its password under %c, %d, %t,
// %U and the rest, which is a check agreeing with the thing it was meant to
// refute.
//
// What answers all of them is a Format method, because package fmt consults a
// Formatter before either of the other two and for every verb. So the widened
// list is also what decides whether a driver has written one.
//
// %p is driven by [addressVerbs] rather than here, because package fmt answers
// it from the operand's address before it consults any method, and only some
// operands have one.
//
// %w is not driven at all and cannot be. Package fmt rejects it for an operand
// that is not an error before it looks for a Formatter, and the rejection is
// itself the report that restarts the walk, so it reaches the fields of every
// operand whatever methods that operand has. It is the residual [Hidden]
// describes with a different cause, and item 1 carries it as an undecided
// clause. What stands between a program and it is go vet, which refuses that
// verb in a literal format string outside Errorf.
//
// It is a function rather than a table because this repository keeps no
// package-level state.
func printingVerbs() []string {
	verbs := []rune{'v', 'b', 'c', 'd', 'o', 'O', 'q', 'x', 'X', 'U', 'e', 'E', 'f', 'F', 'g', 'G', 's', 't', 'T'}
	out := make([]string, 0, 3*len(verbs))
	for _, verb := range verbs {
		out = append(out,
			"%"+string(verb),
			"%+"+string(verb),
			"%#"+string(verb))
	}
	return out
}

// addressVerbs are the verbs package fmt answers from the operand's address.
//
// They are driven against the values that have one, which is what [hasAddress]
// decides. A value that has none is where this check stops and says so: package
// fmt reports %p of such a value as a verb that did not suit it and then walks
// it with every method turned off, exactly as it does for a value reached
// through somebody else's unexported field, and a method cannot be reached on
// either path. [Hidden] documents that residual and item 1 carries it as an
// undecided clause beside %w, which has the same cause.
func addressVerbs() []string { return []string{"%p", "%+p", "%#p"} }

// hasAddress reports whether package fmt will answer %p from the value rather
// than report it as a verb that did not suit.
func hasAddress(value any) bool {
	v := reflect.ValueOf(value)
	if !v.IsValid() {
		return false
	}
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer,
		reflect.Slice, reflect.UnsafePointer:
		return true
	default:
		return false
	}
}

// Hidden returns a value wrapped so that a printer cannot ask it anything.
//
// It is how a driver says that one of its values must be safe to print from
// inside somebody else's type as well as on its own. Package fmt will not call
// String, GoString, Format or LogValue on a value it reached through an
// unexported field, because such a value cannot be turned back into an
// interface, so a type that answers for itself when printed directly can still
// be walked field by field when it is printed as part of something larger.
// Wrapping it here is what tells the check to look at that case.
//
// A driver wraps the values it builds, which is its store. It must not wrap a
// configuration whose credential is an ordinary string field: nothing can save
// that one, because the walk reaches the field itself and prints it, and a
// check asking for the impossible is a check somebody deletes.
func Hidden(value any) any { return hidden{value: value} }

// hidden is the wrapper [Hidden] returns. The field is unexported because that
// is the whole of what it is for.
type hidden struct{ value any }

// item1Printing drives every value the driver builds through the printers a
// program has.
//
// The rendering check beside it decides what Config.String returns, which is
// what a driver controls. This decides what happens when nobody calls it: a
// printer walking a struct by reflection reaches the fields a method would have
// hidden, and a credential a driver kept by value is printed in full. Section
// 1 says a credential appears in no log, and a log line is written by whatever
// verb the person writing it reached for.
func item1Printing(t *testing.T, s Subject) {
	if s.Construction.Printed == nil {
		t.Fatal("the driver named no value for this check to print, so nothing decides whether printing one of its values writes a credential")
	}
	values := s.Construction.Printed(t)
	if len(values) == 0 {
		t.Fatal("the driver named an empty list of values to print, so nothing decides whether printing one of its values writes a credential")
	}
	if len(s.Construction.Secrets) == 0 {
		t.Fatal("the driver named no credential, so printing its values decides nothing")
	}

	// A credential held as bytes is printed as a list of numbers rather than as
	// its text, so a search for the text alone would report a leak of key
	// material as clean. Every form a printer can produce is searched for
	// instead.
	forms := printedForms(s.Construction.Secrets)

	for _, printable := range values {
		t.Run(printable.Name, func(t *testing.T) {
			for _, r := range renderingsOf(printable.Name, printable.Value) {
				assertNoPrintedSecret(t, r.what, r.text, forms)
			}
		})
	}
}

// item1LifecycleLog holds the records a driver writes to the same rule its
// renderings are held to.
//
// the instrumentation attachment says a driver accepts a logger for open, health check, probe outcome
// and close, and this is the only check that reads what those records contain.
// The machinery beside it is thorough about the neighbouring question:
// Construction carries Render, Secrets, Printed and PrintsASecret,
// printedForms knows the shapes a secret takes when a printer reaches it, and
// CheckPrintedSecrets scans source for the shape that prints a text containing
// one. Between them they cover what a program hands a printer. None of them
// sees the attribute list a driver passes to Logger.Info.
//
// The second half is the defaults clause of the telemetry contract, which said that core
// and drivers emit no logs by default and which nothing had ever driven. A
// handler is installed as the process default and the store is opened with no
// logger; a driver that reached for slog.Default rather than for the logger it
// was given writes into it, and this is where that is found.
func item1LifecycleLog(t *testing.T, s Subject) {
	forms := printedForms(s.Construction.Secrets)

	t.Run("WithALogger", func(t *testing.T) {
		capture := &capturingHandler{}
		if err := s.Construction.Logged(t, slog.New(capture)); err != nil {
			t.Fatalf("opening with a logger: %v", err)
		}
		records := capture.text()
		if records == "" {
			t.Fatal("opening and closing the store with a logger wrote no record at all, " +
				"so this check decided nothing; the instrumentation attachment says a driver logs open, health check, " +
				"probe outcome and close")
		}
		assertNoPrintedSecret(t, "a lifecycle record", records, forms)
	})

	t.Run("WithNoLogger", func(t *testing.T) {
		capture := &capturingHandler{}
		previous := slog.Default()
		slog.SetDefault(slog.New(capture))
		t.Cleanup(func() { slog.SetDefault(previous) })

		if err := s.Construction.Logged(t, nil); err != nil {
			t.Fatalf("opening with no logger: %v", err)
		}
		if records := capture.text(); records != "" {
			t.Errorf("a store opened with no logger wrote to the default one:\n%s", records)
		}
	})
}

// capturingHandler keeps every record written through it, keys and values
// together.
//
// The formatted line would answer a different question. The rule is about what
// reaches an attribute, and a handler that dropped one while rendering it would
// make a broken check pass.
type capturingHandler struct {
	mu      sync.Mutex
	written strings.Builder
}

// Enabled reports true for everything, because a record this check would miss
// is a record a program with debug logging on would see.
func (h *capturingHandler) Enabled(context.Context, slog.Level) bool { return true }

// Handle writes the record's message and every attribute into the buffer.
func (h *capturingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.written.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		h.written.WriteString(" ")
		h.written.WriteString(a.Key)
		h.written.WriteString("=")
		h.written.WriteString(a.Value.String())
		return true
	})
	h.written.WriteString("\n")
	return nil
}

// WithAttrs keeps the same buffer, so that a driver that groups its attributes
// is still read.
func (h *capturingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

// WithGroup keeps the same buffer, for the reason WithAttrs does.
func (h *capturingHandler) WithGroup(string) slog.Handler { return h }

// text is everything captured.
func (h *capturingHandler) text() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.written.String()
}

// item1DeclaredLeaks holds every value a driver declared it cannot protect to
// still being one that needs protecting.
//
// It is the check written backwards, and that is the point of it. A leak in
// somebody else's type cannot be closed here and can only be documented, and a
// document about a leak that has since been fixed is worse than no document:
// the next reader believes an escape hatch is dangerous when it is not, and the
// warning stays in the driver's documentation for years. So the declaration is
// driven, and a run that can no longer find the credential fails and says what
// to do about it.
//
// It searches the same renderings the check beside it searches, through the
// same function, because a leak declared against a rendering nobody drives
// would be a declaration nothing could ever retire.
func item1DeclaredLeaks(t *testing.T, s Subject) {
	forms := printedForms(s.Construction.Secrets)

	for _, leak := range s.Construction.PrintsASecret {
		t.Run(leak.Name, func(t *testing.T) {
			if leak.Build == nil {
				t.Fatalf("%s is declared to print a credential and supplies nothing to build, so the declaration can never be retired", leak.Name)
			}
			if strings.TrimSpace(leak.Why) == "" {
				t.Fatalf("%s is declared to print a credential and says nothing about what keeps it in the open, and the reason is what the report prints", leak.Name)
			}
			renderings := renderingsOf(leak.Name, leak.Build(t))
			for _, r := range renderings {
				for _, form := range forms {
					if strings.Contains(r.text, form.text) {
						return
					}
				}
			}
			t.Errorf("%s is declared to print a credential and prints none in any of the %d renderings driven here; if the library behind it has stopped keeping the credential where a printer reaches it then this is good news, and the declaration is to be deleted and the value moved into the list the check beside this one drives",
				leak.Name, len(renderings))
		})
	}
}

// renderingsOf returns every text a program can get a value out of: package
// fmt's verbs, both standard log/slog handlers and the JSON encoder.
//
// The two printing checks share it and have to. One requires that no credential
// appears in any of these and the other requires that one still does, and two
// lists that had drifted apart would let a driver declare a leak against a
// rendering nothing drives, which is a declaration no run could ever retire.
func renderingsOf(name string, value any) []rendering {
	verbs := printingVerbs()
	if hasAddress(value) {
		verbs = append(verbs, addressVerbs()...)
	}
	out := make([]rendering, 0, len(verbs)+3)
	for _, verb := range verbs {
		out = append(out, rendering{what: name + " formatted with " + verb, text: fmt.Sprintf(verb, value)})
	}
	for _, logged := range loggedForms(value) {
		out = append(out, rendering{what: name + " logged through " + logged.what, text: logged.text})
	}
	if encoded, ok := marshalledForm(value); ok {
		out = append(out, rendering{what: name + " marshalled by encoding/json", text: encoded})
	}
	return out
}

// marshalledForm encodes a value as JSON and reports whether anything was
// written.
//
// It is the third way out of a program, beside a printer and a logger, and it
// is the one neither of the others covers: package encoding/json consults
// String, GoString, Format and LogValue for nothing at all. It walks the
// exported fields, writes a password as a string and key material as base64,
// and a program that dumps its configuration at startup as JSON has written
// both. A value the encoder refuses is reported as nothing written, because
// nothing was.
func marshalledForm(value any) (string, bool) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", false
	}
	return string(encoded), true
}

// printedForm is one rendering of one credential.
type printedForm struct {
	// secret is the credential's index in the list the driver named, so that a
	// failure says which credential leaked without quoting it.
	secret int
	// what names the rendering, so that a failure says whether the credential
	// appeared as its text or as the bytes behind it.
	what string
	// text is what a printer would have to contain for this to be a leak.
	text string
}

// assertNoPrintedSecret fails when a rendering carries a credential in any of
// the forms a printer can produce.
//
// It reports the credential's index and the form rather than the credential,
// for the reason [assertNoSecret] does: a test log is read by more people than
// a production log and the telemetry contract does not stop at production.
//
// The first matching form is reported and the rest are not. One leak matches
// many of them, because the forms of one credential are renderings of the same
// bytes and several coincide, and a value that leaked under every verb would
// otherwise bury the rest of the run under a thousand lines saying the same
// thing.
func assertNoPrintedSecret(t *testing.T, what, text string, forms []printedForm) {
	t.Helper()
	for _, form := range forms {
		if strings.Contains(text, form.text) {
			t.Errorf("%s contains the credential at index %d of the secrets the driver named, %s",
				what, form.secret, form.what)
			return
		}
	}
}

// printedForms returns every rendering a printer or an encoder can give a
// credential.
//
// The forms are derived from the verbs the check drives rather than written
// down, and that is the whole of what keeps this honest. The list used to be
// written down and it was short twice: once of the base64 an encoder writes,
// found only because a type with no MarshalJSON passed by writing a credential
// in a form nothing searched for, and once of the unbroken run of hexadecimal
// digits %x and %X give, with both of those verbs in the driven list the whole
// time. Reading the list of unmatched renderings afterwards showed the hole was
// wider than either: a credential held as bytes is written as spaced characters
// by %c, as code points by %U, in binary by %b, in octal by %o and %O, and as a
// list of package fmt's own element-by-element reports by every floating point
// verb. Every one of those is the credential, legibly, in a log.
//
// So each verb is applied to the credential as text and to the bytes behind it,
// which are the two shapes a driver holds one in, and what comes out is what a
// search has to find. A field of a struct is printed with the verb the printer
// was given, so the text this produces for a verb is the text that verb writes
// for that field.
//
// Five forms are not a verb's whole output and are here beside them. The
// base64 is what package encoding/json writes bytes as and no verb produces it.
// The braced list is the %#v one with the type in front of it removed, because
// that type is not the same in the two places it appears: a byte slice printed
// on its own says []byte and the same slice printed as a struct's field says
// []uint8, so the derived form would match one and miss the other. The
// Go-quoted form is %q with its own quotes removed, because a handler that
// quotes puts the quotes round the line rather than round the credential. The
// last two are what the two JSON encoders write a credential held as a string
// as, which is not its own text once it holds a character either of them
// escapes; [jsonStringForms] says which characters and why there are two.
//
// %T is the one verb left out, and it has to be: it renders any string as
// "string" and any byte slice as "[]uint8", which are not the credential and
// which appear in almost any rendering of anything. Package fmt answers that
// verb from the operand's type before it consults a method at all, and a type
// name is not a secret. The test beside this one holds that exclusion to being
// the only one.
func printedForms(secrets []string) []printedForm {
	verbs := formVerbs()
	out := make([]printedForm, 0, (2*len(verbs)+5)*len(secrets))
	for i, secret := range secrets {
		if secret == "" {
			continue
		}
		for _, verb := range verbs {
			out = append(out,
				printedForm{secret: i, what: "as " + verb + " of its text", text: fmt.Sprintf(verb, secret)},
				printedForm{secret: i, what: "as " + verb + " of the bytes behind it", text: fmt.Sprintf(verb, []byte(secret))})
		}
		braced := fmt.Sprintf("%#v", []byte(secret))
		if at := strings.IndexByte(braced, '{'); at >= 0 {
			braced = braced[at:]
		}
		out = append(out,
			printedForm{secret: i, what: "as the braced list of hexadecimal bytes behind it", text: braced},
			printedForm{secret: i, what: "as the base64 an encoder writes bytes as", text: base64.StdEncoding.EncodeToString([]byte(secret))})
		// %q with its own quotes taken off, for the reason the braced list has
		// its type taken off. The text handler of log/slog quotes a value that
		// needs quoting, and what it writes then is the escaped text inside
		// quotes of its own around something larger, rather than the quoted
		// string the verb produces. A credential holding a control character is
		// in neither its own text nor the whole %q form, and this is the shape
		// the handler really wrote it in.
		if quoted := fmt.Sprintf("%q", secret); len(quoted) > 2 {
			out = append(out, printedForm{
				secret: i,
				what:   "as the Go-quoted text inside quotes a handler put round something larger",
				text:   quoted[1 : len(quoted)-1],
			})
		}
		for _, escaped := range jsonStringForms(secret) {
			out = append(out, printedForm{secret: i, what: escaped.what, text: escaped.text})
		}
	}
	return out
}

// jsonStringForms returns what each of the two JSON encoders in play writes a
// credential as when it is a string.
//
// A form for each, because the two do not escape the same characters and
// neither writes the credential's own text once it holds one of them.
// [json.Marshal] replaces <, > and & with their \u escapes, which is the
// behaviour a reader demonstrated with a credential holding all three: it was
// written in full into a rendering that matched no form and the check read it
// as clean. The encoder log/slog's JSON handler uses turns that behaviour off
// and still escapes the quote, the backslash and the control characters, so a
// credential holding one of those is again in neither the text form nor the
// other encoder's.
//
// They are derived by running the encoders rather than by writing the escapes
// down, which is the discipline the rest of this function follows and for the
// same reason: a list of escapes written here would be this repository's
// opinion of what encoding/json does, and what is wanted is what it does.
//
// The surrounding quotes are removed because what a search needs is the text
// inside them: the credential is a field of something larger and the encoder
// writes the quotes around the field rather than around the credential.
func jsonStringForms(secret string) []rendering {
	out := make([]rendering, 0, 2)
	if escaped, ok := unquotedJSON(func(e *json.Encoder) { e.SetEscapeHTML(true) }, secret); ok {
		out = append(out, rendering{what: "as the string encoding/json writes, with the escapes it gives <, > and &", text: escaped})
	}
	if escaped, ok := unquotedJSON(func(e *json.Encoder) { e.SetEscapeHTML(false) }, secret); ok {
		out = append(out, rendering{what: "as the string a JSON encoder writes when it leaves <, > and & alone, which is the one log/slog uses", text: escaped})
	}
	return out
}

// unquotedJSON encodes a string with the encoder the caller configures and
// returns it without its surrounding quotes.
//
// A value the encoder refuses is reported as nothing produced rather than as an
// empty form, because an empty form is contained in every text and would make
// every rendering look like a leak.
func unquotedJSON(configure func(*json.Encoder), secret string) (string, bool) {
	var buf strings.Builder
	encoder := json.NewEncoder(&buf)
	configure(encoder)
	if err := encoder.Encode(secret); err != nil {
		return "", false
	}
	// Encode writes a newline after the value, which is the encoder's
	// framing rather than part of what it wrote for the string.
	written := strings.TrimSuffix(buf.String(), "\n")
	if len(written) < 2 || written[0] != '"' || written[len(written)-1] != '"' {
		return "", false
	}
	inner := written[1 : len(written)-1]
	if inner == "" {
		return "", false
	}
	return inner, true
}

// formVerbs are the verbs a credential's renderings are derived from, which is
// every verb the check drives except the one that renders a type name.
func formVerbs() []string {
	driven := printingVerbs()
	out := make([]string, 0, len(driven))
	for _, verb := range driven {
		if !strings.ContainsRune(verb, 'T') {
			out = append(out, verb)
		}
	}
	return out
}

// rendering is one text a program can get a value out of, and what produced it.
//
// The name is what a failure quotes, and it is the whole of what a failure may
// quote: the text is the thing under suspicion of carrying a credential.
type rendering struct {
	what string
	text string
}

// loggedForms logs a value through both standard handlers and returns what each
// wrote.
//
// Both, because they fail differently. The text handler formats an arbitrary
// value with %+v, so it inherits everything the verbs inherit; the JSON handler
// marshals it instead, so a field a struct tag never hid is written as JSON
// whatever String and GoString say. A driver that redacted only for fmt passes
// one and fails the other.
func loggedForms(value any) []rendering {
	var text, structured strings.Builder
	options := &slog.HandlerOptions{Level: slog.LevelDebug}
	slog.New(slog.NewTextHandler(&text, options)).Info("printed", "value", value)
	slog.New(slog.NewJSONHandler(&structured, options)).Info("printed", "value", value)
	return []rendering{
		{what: "a text handler", text: text.String()},
		{what: "a JSON handler", text: structured.String()},
	}
}

// item1Bounded measures the health check against the bound the driver declares.
func item1Bounded(t *testing.T, s Subject) {
	start := time.Now()
	store, err := s.Construction.Unreachable(t)
	took := time.Since(start)
	if store != nil {
		closeStore(t, store)
	}
	if err == nil {
		t.Error("a store opened against an address that cannot answer, so the health check did not happen")
	}
	// The bound is what the driver promised, and a health check that overruns
	// it holds up every process that starts with this store in it.
	if limit := s.Construction.Bound + s.Construction.Bound/2; took > limit {
		t.Errorf("the constructor took %v against an unreachable address, beyond its declared bound of %v",
			took, s.Construction.Bound)
	}
}

// assertNoSecret fails when text carries one of the values the driver named as
// a credential.
//
// The failure names the secret's position rather than the secret, because a
// test log is read by more people than a production log and the telemetry contract does not
// stop at production.
// withoutSecrets replaces every credential the driver named with a marker, so
// that a failure may quote an error without putting a password in a test log.
//
// A test log is read by more people than a production log and is kept in more
// places, which is why [assertNoSecret] names the index of a credential rather
// than the credential. A failure message that quotes the error it is about has
// the same obligation: the message is most useful when it carries the text, and
// the text is exactly where the password is.
func withoutSecrets(text string, secrets []string) string {
	for i, secret := range secrets {
		if secret == "" {
			continue
		}
		text = strings.ReplaceAll(text, secret, "<secret "+strconv.Itoa(i)+">")
	}
	return text
}

func assertNoSecret(t *testing.T, what, text string, secrets []string) {
	t.Helper()
	for i, secret := range secrets {
		if secret == "" {
			continue
		}
		if strings.Contains(text, secret) {
			t.Errorf("%s contains the credential at index %d of the secrets the driver named", what, i)
		}
	}
}
