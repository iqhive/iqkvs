// Package dsn parses connection strings and opens stores from them.
//
// It exists alongside the explicit constructors, not instead of them. A program
// that knows which backend it uses should say so in Go, where the compiler
// checks it. A program whose backend is chosen by configuration needs a string,
// and this is that string.
//
// # Unknown parameters are errors
//
// `redis://host?shrads=256` does not silently use the default shard count. It
// fails, names the parameter, and suggests `shards` if that is close enough.
// The alternative, which most connection-string parsers choose, means a typo in
// a deployment configuration produces a store that works and is configured
// differently from what was written down, and nobody finds out until the
// symptom is a performance problem months later.
//
// A query that cannot be read is an error for the same reason, and so is a
// parameter given twice in different case.
//
// # No global state by default
//
// A registry is a value. Drivers do not register themselves in an init
// function, because that makes the set of available schemes depend on which
// packages happened to be linked in, and makes two tests in one binary
// interfere. A program that wants the convenience asks for it explicitly, and
// there is one shared registry available for that.
package dsn

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// URL is a parsed connection string.
type URL struct {
	// Scheme selects the driver, for example "redis" or "memory".
	Scheme string
	// Hosts are the addresses, in the order given.
	Hosts []string
	// User and Password are the credentials, if any.
	User     string
	Password string
	// Path is what followed the host, exactly as it was written.
	//
	// The leading slash is kept, because for a filesystem driver it is the
	// difference between an absolute and a relative path, and trimming it
	// turns "file:///var/lib/kv" into a directory beside the working
	// directory. Drivers that address a database or a table by name want the
	// pieces instead, and call PathSegments.
	Path string
	// Query holds the parameters, and records which have been read.
	Query *Params
	// Raw is the original string with credentials removed, for error messages.
	Raw string
}

// String returns the connection string with credentials removed.
func (u URL) String() string { return u.Raw }

// GoString renders the same text for %#v.
//
// The verb asks for Go source, and the Go source for this value has the
// password in it, so what it prints is the redacted string instead. It is kept
// beside [URL.Format] because a caller may hold a URL behind a fmt.GoStringer
// and ask it directly, and the two must not disagree.
func (u URL) GoString() string { return u.Raw }

// Format renders the redacted string under every verb a printer has.
//
// String answers %v, %s, %q, %x and %X and nothing else. Every other verb, %d
// and %#v among them, made package fmt report a verb that did not suit the
// value by walking its fields, and one of those fields is Password. A Formatter
// is consulted first and for every verb, so this is where that is closed;
// [driverutil.FormatRedacted] says what each verb then prints.
func (u URL) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, u.Raw) }

// LogValue renders the redacted string for log/slog.
//
// A handler is given the value rather than a string, and the JSON handler
// marshals what it is given. Resolving to text first is what keeps the
// password out of that handler's output, and every handler resolves.
func (u URL) LogValue() slog.Value { return slog.StringValue(u.Raw) }

// MarshalJSON renders the redacted string for encoding/json, which consults
// none of the printing methods and would otherwise write every exported field,
// Password among them.
//
// What is given up is a JSON round trip through this type, which nothing
// needs: a connection string is kept as text and [Parse] reads it back.
func (u URL) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(u.Raw) }

// PathSegments splits the path on "/", discarding empty pieces.
//
// It lets a driver read individual path components from a connection URL
// such as "example://host/first/second", without
// having to decide for itself what a leading or doubled slash means.
func (u URL) PathSegments() []string {
	var out []string
	for part := range strings.SplitSeq(u.Path, "/") {
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

// Params holds the query parameters and tracks which a driver consumed.
//
// The tracking is the point. A driver reads the parameters it knows about, and
// whatever is left over is a mistake in the caller's configuration: a
// misspelling, a parameter meant for a different backend, or one that no longer
// exists. Without tracking, all three are silent.
//
// A nil Params holds no parameters, so a URL built by hand with no Query reads
// as a connection string with no query rather than panicking.
type Params struct {
	values map[string][]string
	used   map[string]bool
	scheme string
}

func newParams(scheme string, values url.Values) (*Params, error) {
	p := &Params{values: map[string][]string{}, used: map[string]bool{}, scheme: scheme}
	for k, v := range values {
		name := strings.ToLower(k)
		if _, exists := p.values[name]; exists {
			// Map order would otherwise choose which spelling wins, so the same
			// string could open two differently configured stores.
			return nil, fmt.Errorf("%w: the %q parameter is given more than once in different case",
				iqkvs.ErrInvalidArgument, redactName(name))
		}
		p.values[name] = v
	}
	return p, nil
}

// Has reports whether a parameter was given, and marks it read.
func (p *Params) Has(name string) bool {
	if p == nil {
		return false
	}
	name = strings.ToLower(name)
	p.used[name] = true
	_, ok := p.values[name]
	return ok
}

// String returns a string parameter.
func (p *Params) String(name string) (string, bool) {
	if p == nil {
		return "", false
	}
	name = strings.ToLower(name)
	p.used[name] = true
	v, ok := p.values[name]
	if !ok || len(v) == 0 {
		return "", false
	}
	return v[0], true
}

// Bool returns a boolean parameter.
//
// It accepts the spellings people actually write, because a configuration that
// says "yes" and is read as false is worse than one that fails.
func (p *Params) Bool(name string) (bool, bool, error) {
	raw, ok := p.String(name)
	if !ok {
		return false, false, nil
	}
	switch strings.ToLower(raw) {
	case "1", "t", "true", "yes", "on":
		return true, true, nil
	case "0", "f", "false", "no", "off":
		return false, true, nil
	case "":
		// A bare parameter, as in "?tls", means true.
		return true, true, nil
	default:
		return false, true, p.invalid(name, "a boolean")
	}
}

// Int returns an integer parameter.
func (p *Params) Int(name string) (int, bool, error) {
	raw, ok := p.String(name)
	if !ok {
		return 0, false, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, true, p.invalid(name, "an integer")
	}
	return v, true, nil
}

// Duration returns a duration parameter, in Go's syntax.
func (p *Params) Duration(name string) (time.Duration, bool, error) {
	raw, ok := p.String(name)
	if !ok {
		return 0, false, nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return 0, true, p.invalid(name, "a duration such as 100ms or 5s")
	}
	return v, true, nil
}

// Size returns a byte-size parameter, accepting suffixes such as KiB and MB.
func (p *Params) Size(name string) (int64, bool, error) {
	raw, ok := p.String(name)
	if !ok {
		return 0, false, nil
	}
	v, err := ParseSize(raw)
	if err != nil {
		return 0, true, p.invalid(name, "a size such as 64KiB or 2MB")
	}
	return v, true, nil
}

// Enum returns a parameter restricted to a set of values.
func (p *Params) Enum(name string, allowed ...string) (string, bool, error) {
	raw, ok := p.String(name)
	if !ok {
		return "", false, nil
	}
	lower := strings.ToLower(raw)
	for _, a := range allowed {
		if lower == strings.ToLower(a) {
			return a, true, nil
		}
	}
	return "", true, p.invalid(name, "one of "+strings.Join(allowed, ", "))
}

// List returns a comma-separated parameter.
func (p *Params) List(name string) ([]string, bool) {
	raw, ok := p.String(name)
	if !ok {
		return nil, false
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out, true
}

// invalid leaves the value out of the message, because a value can be a
// credential and the message is about to be logged.
func (p *Params) invalid(name, want string) error {
	return fmt.Errorf("%w: the %s parameter is not %s", iqkvs.ErrInvalidArgument, name, want)
}

// Unused returns the parameters nothing read, in a stable order.
func (p *Params) Unused() []string {
	if p == nil {
		return nil
	}
	var out []string
	for k := range p.values {
		if !p.used[k] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// Known returns the parameters something read, in a stable order. It is what a
// suggestion is drawn from.
func (p *Params) Known() []string {
	if p == nil {
		return nil
	}
	out := make([]string, 0, len(p.used))
	for k := range p.used {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// UnknownParamError reports a parameter nothing recognised.
type UnknownParamError struct {
	// Scheme is the connection string's scheme.
	Scheme string
	// Name is the unrecognised parameter.
	Name string
	// Suggestion is the parameter it was probably meant to be, if one is close
	// enough to be worth naming.
	Suggestion string
	// Known lists the parameters this driver does recognise.
	Known []string
}

// Error describes the unrecognised parameter and, where possible, what was
// probably meant.
//
// The name is redacted before it is quoted. A parameter name has no business
// holding a credential, which is exactly why one can: a connection string
// mistyped badly enough puts its whole text, userinfo and all, where a name
// belongs, and this message then carries the password into whatever logs it.
// The driver's own fuzzer found that within seconds of being pointed at it.
func (e *UnknownParamError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "iqkvs/dsn: %s: unknown parameter %q", e.Scheme, redactName(e.Name))
	switch {
	case e.Suggestion != "":
		fmt.Fprintf(&b, "; did you mean %q?", e.Suggestion)
	default:
		if len(e.Known) > 0 {
			fmt.Fprintf(&b, "; this driver accepts: %s", strings.Join(e.Known, ", "))
		}
	}
	return b.String()
}

// Unwrap makes the error recognisable as a caller mistake.
func (e *UnknownParamError) Unwrap() error { return iqkvs.ErrInvalidArgument }

// CheckUnused returns an error for any parameter nothing read.
//
// A driver calls it after reading its own configuration. It is the mechanism
// that turns a misspelled parameter from a silent default into a startup
// failure.
func (p *Params) CheckUnused() error {
	unused := p.Unused()
	if len(unused) == 0 {
		return nil
	}
	known := p.Known()
	return &UnknownParamError{
		Scheme:     p.scheme,
		Name:       unused[0],
		Suggestion: Suggest(unused[0], known),
		Known:      known,
	}
}

// Suggest returns the candidate closest to name, if one is close enough to be
// worth offering.
//
// One edit away, treating case, underscores and hyphens as equivalent, because
// those are the differences people actually type. Offering something further
// away sends the reader looking in the wrong place, which is worse than saying
// nothing.
func Suggest(name string, candidates []string) string {
	normalise := func(s string) string {
		s = strings.ToLower(s)
		s = strings.ReplaceAll(s, "_", "")
		return strings.ReplaceAll(s, "-", "")
	}
	target := normalise(name)

	best, bestDistance := "", 3
	for _, c := range candidates {
		d := editDistance(target, normalise(c))
		if d < bestDistance {
			best, bestDistance = c, d
		}
	}
	if bestDistance > 2 {
		return ""
	}
	return best
}

// editDistance returns the Damerau-Levenshtein distance, which counts a
// transposition as one edit rather than two.
//
// That matters here: "shrads" for "shards" is a transposition, and it is the
// single most common way a parameter name is mistyped.
func editDistance(a, b string) int {
	if a == b {
		return 0
	}
	if len(a) == 0 {
		return len(b)
	}
	if len(b) == 0 {
		return len(a)
	}

	prev2 := make([]int, len(b)+1)
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}

	for i := 1; i <= len(a); i++ {
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(cur[j-1]+1, prev[j]+1, prev[j-1]+cost)
			if i > 1 && j > 1 && a[i-1] == b[j-2] && a[i-2] == b[j-1] {
				cur[j] = min(cur[j], prev2[j-2]+1)
			}
		}
		prev2, prev, cur = prev, cur, prev2
	}
	return prev[len(b)]
}

// ParseSize reads a byte size, with or without a unit suffix.
//
// Both conventions are accepted, because both are written: KiB and its
// relatives are powers of two, KB and its relatives powers of ten. A bare
// number is bytes.
func ParseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty size")
	}

	units := []struct {
		suffix string
		factor int64
	}{
		{"KiB", 1 << 10},
		{"MiB", 1 << 20},
		{"GiB", 1 << 30},
		{"TiB", 1 << 40},
		{"KB", 1000},
		{"MB", 1000 * 1000},
		{"GB", 1000 * 1000 * 1000},
		{"TB", 1000 * 1000 * 1000 * 1000},
		{"K", 1 << 10},
		{"M", 1 << 20},
		{"G", 1 << 30},
		{"T", 1 << 40},
		{"B", 1},
	}
	upper := strings.ToUpper(s)
	for _, u := range units {
		if strings.HasSuffix(upper, strings.ToUpper(u.suffix)) {
			number := strings.TrimSpace(s[:len(s)-len(u.suffix)])
			v, err := strconv.ParseFloat(number, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid size %q", s)
			}
			return int64(v * float64(u.factor)), nil
		}
	}

	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return v, nil
}

// Parse reads a connection string.
//
// It never panics, and its errors quote neither the userinfo nor a parameter's
// value: a connection string that fails to parse is about to be logged.
func Parse(raw string) (URL, error) {
	// The error paths below quote none of the string. Where the credential ends
	// in text that did not parse is a guess, and a wrong guess puts part of a
	// password in a log. net/url's own errors quote their input, so they are
	// not wrapped either.

	// A connection string names a scheme and an authority. Without the "//",
	// "host:6379" parses as the scheme "host" with the opaque part "6379",
	// which is valid to the URL parser and is not what anybody meant.
	if !strings.Contains(raw, "://") {
		return URL{}, fmt.Errorf(
			"%w: the connection string has no scheme; it needs one, as in redis://host:6379",
			iqkvs.ErrInvalidArgument)
	}

	u, err := parseEndpointURL(raw)
	if err != nil {
		return URL{}, fmt.Errorf(
			"%w: cannot parse the connection string; check its scheme, hosts and ports, and percent-encode any reserved character in the user name or password",
			iqkvs.ErrInvalidArgument)
	}
	if u.Scheme == "" {
		return URL{}, fmt.Errorf("%w: the connection string has no scheme", iqkvs.ErrInvalidArgument)
	}
	// URL.Query discards a pair it cannot read. A discarded `ns` opens the
	// whole backend instead of one namespace.
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return URL{}, fmt.Errorf(
			"%w: cannot parse the connection string's parameters; separate them with & and percent-encode any ; or %% in a value",
			iqkvs.ErrInvalidArgument)
	}

	out := URL{
		Scheme: strings.ToLower(u.Scheme),
		Path:   u.Path,
		Raw:    Redact(raw),
	}
	if u.User != nil {
		out.User = u.User.Username()
		out.Password, _ = u.User.Password()
	}
	// Several backends are addressed by a list of hosts, so the comma is part
	// of the authority rather than a parameter.
	if u.Host != "" {
		for h := range strings.SplitSeq(u.Host, ",") {
			if h = strings.TrimSpace(h); h != "" {
				out.Hosts = append(out.Hosts, h)
			}
		}
	}
	// A scheme with no authority, such as memory://readmostly, puts its
	// selector in the host position; one such as file:///var/lib puts it in the
	// path. Both are kept as given.
	out.Query, err = newParams(out.Scheme, query)
	if err != nil {
		return URL{}, err
	}
	return out, nil
}

// A DSN authority may contain several endpoints, while net/url validates one
// host and port at a time. Commas outside the host list belong to the caller.
func parseEndpointURL(raw string) (*url.URL, error) {
	scheme, rest, found := strings.Cut(raw, "://")
	if !found || !strings.Contains(rest, ",") {
		return url.Parse(raw)
	}
	end := strings.IndexAny(rest, "/?#")
	if end < 0 {
		end = len(rest)
	}
	authority := rest[:end]
	hosts := authority
	userinfo := ""
	if user, endpoints, ok := strings.CutLast(authority, "@"); ok {
		userinfo, hosts = user+"@", endpoints
	}
	first, remaining, multiple := strings.Cut(hosts, ",")
	if !multiple {
		return url.Parse(raw)
	}
	u, err := url.Parse(scheme + "://" + userinfo + first + rest[end:])
	if err != nil {
		return nil, err
	}
	decoded := []string{u.Host}
	for endpoint := range strings.SplitSeq(remaining, ",") {
		part, err := url.Parse("//" + endpoint)
		if err != nil {
			return nil, err
		}
		decoded = append(decoded, part.Host)
	}
	u.Host = strings.Join(decoded, ",")
	return u, nil
}

// Redact removes the credential from a connection string.
//
// It works on the text rather than on a parsed URL, because the string most in
// need of redacting is the one that failed to parse: that is exactly when it is
// about to appear in an error message. A parser-based redaction returns such a
// string unchanged, which is how a password reaches a log.
//
// A userinfo with a password keeps its user name and loses the password, as in
// redis://user:***@host. A userinfo with no password is removed whole, as in
// nats://***@host, because a scheme may read it as the credential: the NATS
// client reads nats://token@host as a token. This function sees text rather
// than a driver, so it takes that reading for every scheme, and a Redis user
// name written with no password is removed with it.
func Redact(raw string) string {
	// Two rules, and which applies is decided by whether the string is a URL.
	//
	// In a URL the userinfo ends at the LAST "@" of the authority, not the
	// first, which matters because a password may contain one: in
	// "redis://user:pa@ss@host" the credential runs to the second. Scanning to
	// the first left "ss" in the text. So where an authority can be found, the
	// authority's own rule is used.
	//
	// Everything else gets the scan, from a colon to the next "@", repeated.
	// The strings most in need of redacting are the ones that are not URLs, and
	// each shape a boundary rule could not see was found by a fuzzer: a
	// fragment marker before the "@", a bare "//" with no scheme, two
	// credentials either side of the scheme, a doubled "://" whose authority
	// reads as empty, and an "@" before the credential rather than after it.
	// The scan has no boundary to be wrong about and errs towards removing too
	// much, which is the right way round for text about to be logged.
	// The authority's rule covers the authority. Anything after it gets the scan
	// as well, because a string can carry a credential shape on both sides of
	// one: redacting the authority and returning left the second whole.
	//
	// A string with no scheme is offered to the authority's rule too, because a
	// backend's endpoint list is written that way: etcd takes user:pass@host:2379
	// with no scheme in front of it, and the scan cut such a string at the first
	// "@" and left the tail of a password containing one in the host. Where
	// there is no scheme the authority starts at the beginning, which is where
	// the userinfo of such a string starts.
	start := 0
	switch i := strings.Index(raw, "://"); {
	case i >= 0:
		start = i + 3
	case strings.HasPrefix(raw, "//"):
		// The relative reference of the URL grammar, which names an authority
		// and no scheme. The fuzzer found it as a shape the boundary rule could
		// not see, and it is an authority wherever it is found.
		start = 2
	}
	if out, at, ok := redactAuthority(raw, start); ok {
		return redactFrom(out, at)
	}
	return redactFrom(raw, start)
}

// redactAuthority replaces the password of a well-formed authority, reports
// whether it found one, and says where the rest of the string begins.
//
// The authority begins at offset, which the caller puts after "://" where there
// is a scheme and at the start of the string where there is none, and it ends at
// the first "/", "?" or "#". The userinfo is what precedes its last "@", and the
// password is what follows the first ":" of the userinfo. That is the URL
// grammar, and applying it is what keeps a password containing "@" whole and a
// query containing one untouched.
//
// A userinfo with no ":" in it has no password, and the whole of it is
// replaced, because a scheme may read it as the credential; [Redact] says
// which. A string with no "@" before the first "/" has no userinfo and falls
// through to the scan, which is what leaves a bare host list whole. Text that
// is not an address and has an "@" in that span is treated as an authority
// anyway and loses everything before its last at sign, or between its first
// colon and its last at sign, which is at least as much as the scan removed
// from it and is the direction to err in for text about to be logged.
func redactAuthority(raw string, offset int) (out string, resume int, ok bool) {
	rest := raw[offset:]
	end := len(rest)
	for _, c := range []string{"/", "?", "#"} {
		if i := strings.Index(rest, c); i >= 0 && i < end {
			end = i
		}
	}
	authority := rest[:end]
	at := strings.LastIndex(authority, "@")
	if at < 0 {
		return raw, 0, false
	}
	colon := strings.Index(authority[:at], ":")
	if colon < 0 {
		// A userinfo with no password in it, which some schemes read as the
		// credential itself, so the whole of it goes. An empty one has
		// nothing to remove and falls through as it always did.
		if at == 0 {
			return raw, 0, false
		}
		head := raw[:offset] + "***"
		return head + raw[offset+at:], len(head), true
	}
	head := raw[:offset+colon+1] + "***"
	return head + raw[offset+at:], len(head), true
}

// redactName removes what could be a credential from a parameter name.
//
// An unescaped "?" in a userinfo ends the authority early, so the tail of the
// credential and the host are read as a name. The last "@" is where that tail
// can end, and a colon need not come before it.
func redactName(name string) string {
	if at := strings.LastIndexByte(name, '@'); at >= 0 {
		return "***" + name[at:]
	}
	return name
}

// redactFrom replaces every credential-shaped run at or after start.
//
// A run is a colon and the next "@" after it, and everything between them goes.
// Starting past the scheme is what lets the URL-shaped [Redact] fall back to
// this without calling its own "://" a credential separator.
func redactFrom(raw string, start int) string {
	// Every run is replaced and not just the last, because a refused string can
	// hold more than one: "0:=000000000@://:=000000000@" carries a credential
	// shape on each side of the scheme marker, and redacting from the scheme
	// onwards left the first of them whole.
	var b strings.Builder
	colon := -1
	cut := 0
	for i := start; i < len(raw); i++ {
		switch raw[i] {
		case ':':
			if colon < 0 {
				colon = i
			}
		case '@':
			if colon < 0 {
				continue
			}
			b.WriteString(raw[cut : colon+1])
			b.WriteString("***")
			cut, colon = i, -1
		}
	}
	if cut == 0 {
		return raw
	}
	b.WriteString(raw[cut:])
	return b.String()
}

// Opener creates a store from a parsed connection string.
type Opener func(ctx context.Context, u URL) (iqkvs.Store, error)

// Registry maps schemes to drivers.
//
// It is a value, and a program may have several. That is what keeps two tests
// in one binary from interfering, and what keeps the set of available schemes
// from depending on which packages happened to be linked in.
type Registry struct {
	mu       sync.RWMutex
	openers  map[string]Opener
	grammars map[string]Grammar
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{openers: map[string]Opener{}, grammars: map[string]Grammar{}}
}

// Register adds a driver.
//
// Registering a scheme twice is an error rather than a silent replacement: two
// packages claiming one scheme is a mistake, and whichever wins depends on
// initialisation order, which is not something anybody should be debugging.
func (r *Registry) Register(scheme string, open Opener) error {
	if scheme == "" {
		return fmt.Errorf("%w: a driver cannot register an empty scheme", iqkvs.ErrInvalidArgument)
	}
	if open == nil {
		return fmt.Errorf("%w: the %q driver registered a nil opener", iqkvs.ErrInvalidArgument, scheme)
	}
	scheme = strings.ToLower(scheme)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.openers == nil {
		r.openers = map[string]Opener{}
	}
	if _, exists := r.openers[scheme]; exists {
		return fmt.Errorf("%w: the scheme %q is already registered", iqkvs.ErrInvalidArgument, scheme)
	}
	r.openers[scheme] = open
	return nil
}

// MustRegister adds a driver and panics on failure, for use in package
// initialisation where there is nothing to return an error to.
func (r *Registry) MustRegister(scheme string, open Opener) {
	if err := r.Register(scheme, open); err != nil {
		panic(err.Error())
	}
}

// RegisterGrammar adds a driver under every scheme its grammar names, and keeps
// the grammar so that the registry can be asked what a scheme accepts.
//
// It exists because a tool that wants to print the usage of a scheme had
// nothing to call. Every driver generates a DSNGrammar from its own Config, and
// nothing outside each driver's own tests ever reached one: an Opener carries a
// function and nothing else, so a tool's only alternative was a
// scheme-to-grammar table of its own, which is exactly the mapping written
// twice that the generator exists to prevent and which would have been the
// first thing here to drift.
//
// The schemes come from the grammar rather than from a second argument, so a
// driver restates nothing the generator already emits. A grammar naming no
// scheme is refused, because a driver that registered one would be registering
// nothing.
//
// Registering the same schemes with [Registry.Register] instead is still
// supported and records no grammar; what a caller loses is [Registry.Grammar].
func (r *Registry) RegisterGrammar(open Opener, g Grammar) error {
	if len(g.Schemes) == 0 {
		return fmt.Errorf("%w: a driver registered a grammar naming no scheme", iqkvs.ErrInvalidArgument)
	}
	for _, scheme := range g.Schemes {
		if err := r.Register(scheme, open); err != nil {
			return err
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.grammars == nil {
		r.grammars = map[string]Grammar{}
	}
	for _, scheme := range g.Schemes {
		r.grammars[strings.ToLower(scheme)] = g
	}
	return nil
}

// MustRegisterGrammar adds a driver and its grammar, and panics on failure.
func (r *Registry) MustRegisterGrammar(open Opener, g Grammar) {
	if err := r.RegisterGrammar(open, g); err != nil {
		panic(err.Error())
	}
}

// Grammar returns what a scheme accepts, and whether the scheme was registered
// with one.
//
// A scheme registered through [Registry.Register] has an opener and no grammar,
// which is reported as not found rather than as an empty grammar: an empty
// grammar renders as a connection string taking no parameters, which is a
// different claim from "this driver did not say".
func (r *Registry) Grammar(scheme string) (Grammar, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	g, ok := r.grammars[strings.ToLower(scheme)]
	return g, ok
}

// Grammars returns every grammar the registry holds, one per driver rather than
// one per scheme, in the order of the first scheme each names.
//
// One per driver because a driver answering to four schemes registered one
// grammar naming all four, and a tool printing it four times would be printing
// the same paragraph four times.
func (r *Registry) Grammars() []Grammar {
	r.mu.RLock()
	defer r.mu.RUnlock()

	seen := map[string]bool{}
	out := make([]Grammar, 0, len(r.grammars))
	for _, scheme := range r.schemesLocked() {
		g, ok := r.grammars[scheme]
		if !ok || len(g.Schemes) == 0 {
			continue
		}
		first := strings.ToLower(g.Schemes[0])
		if seen[first] {
			continue
		}
		seen[first] = true
		out = append(out, g)
	}
	return out
}

// schemesLocked is [Registry.Schemes] for a caller that already holds the lock.
func (r *Registry) schemesLocked() []string {
	out := make([]string, 0, len(r.openers))
	for s := range r.openers {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// Schemes returns the registered schemes, in order.
func (r *Registry) Schemes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]string, 0, len(r.openers))
	for s := range r.openers {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// Open creates a store from a connection string.
//
// Two parameters are handled here rather than by any driver, because they mean
// the same thing for every backend: `ns` wraps the store in a namespace, and
// `timeout` bounds every operation. An empty `ns` and a `timeout` that is not
// positive are errors, because the store would otherwise open with no namespace
// or no bound when the string asked for one.
func (r *Registry) Open(ctx context.Context, raw string) (iqkvs.Store, error) {
	u, err := Parse(raw)
	if err != nil {
		return nil, err
	}

	r.mu.RLock()
	open, ok := r.openers[u.Scheme]
	schemes := make([]string, 0, len(r.openers))
	for s := range r.openers {
		schemes = append(schemes, s)
	}
	r.mu.RUnlock()

	if !ok {
		sort.Strings(schemes)
		suggestion := Suggest(u.Scheme, schemes)
		msg := fmt.Sprintf("iqkvs/dsn: no driver registered for scheme %q", u.Scheme)
		switch {
		case suggestion != "":
			msg += fmt.Sprintf("; did you mean %q?", suggestion)
		case len(schemes) > 0:
			msg += "; registered: " + strings.Join(schemes, ", ")
		default:
			msg += "; no drivers are registered, so register one with its Register function"
		}
		return nil, fmt.Errorf("%w: %s", iqkvs.ErrUnsupported, msg)
	}

	// Read the shared parameters before the driver sees them, so it does not
	// report them as unknown.
	namespacePrefix, hasNamespace := u.Query.String("ns")
	if hasNamespace && namespacePrefix == "" {
		return nil, fmt.Errorf("%w: the ns parameter is empty", iqkvs.ErrInvalidArgument)
	}
	timeout, hasTimeout, err := u.Query.Duration("timeout")
	if err != nil {
		return nil, err
	}
	if hasTimeout && timeout <= 0 {
		return nil, u.Query.invalid("timeout", "a positive duration")
	}

	store, err := open(ctx, u)
	if err != nil {
		return nil, err
	}

	if hasTimeout {
		store = iqkvs.WithTimeout(store, timeout)
	}
	if hasNamespace {
		store = wrapNamespace(store, namespacePrefix)
	}
	return store, nil
}

// Int64 returns a 64-bit integer parameter.
//
// It exists separately from Int because a limit expressed in bytes exceeds the
// range of an int on a 32-bit build, and silently truncating it there produces
// a store that enforces a limit nobody configured.
func (p *Params) Int64(name string) (int64, bool, error) {
	raw, ok := p.String(name)
	if !ok {
		return 0, false, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, true, p.invalid(name, "an integer")
	}
	return v, true, nil
}
