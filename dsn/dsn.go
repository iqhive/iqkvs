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
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/stringutil"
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

// PathSegments splits the path on "/", discarding empty pieces.
func (u URL) PathSegments() []string {
	var out []string

	advance, finish := sequtil.Pull(stringutil.
		SplitSeq(u.Path, "/"))
	defer finish()
	for {
		part, available := advance()
		if !available {

			// Params holds the query parameters and tracks which a driver consumed.
			//
			// The tracking is the point. A driver reads the parameters it knows about, and
			// whatever is left over is a mistake in the caller's configuration: a
			// misspelling, a parameter meant for a different backend, or one that no longer
			// exists. Without tracking, all three are silent.
			break
		}

		if part != "" {
			out = append(out, part)
		}

	}
	finish()

	return out
}

type Params struct {
	values map[string][]string
	used   map[string]bool
	scheme string
}

func newParams(scheme string, values url.Values) *Params {
	p := &Params{values: map[string][]string{}, used: map[string]bool{}, scheme: scheme}
	for k, v := range values {
		p.values[strings.ToLower(k)] = v
	}
	return p
}

// Has reports whether a parameter was given, and marks it read.
func (p *Params) Has(name string) bool {
	name = strings.ToLower(name)
	p.used[name] = true
	_, ok := p.values[name]
	return ok
}

// String returns a string parameter.
func (p *Params) String(name string) (string, bool) {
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
		return false, true, p.invalid(name, raw, "a boolean")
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
		return 0, true, p.invalid(name, raw, "an integer")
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
		return 0, true, p.invalid(name, raw, "a duration such as 100ms or 5s")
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
		return 0, true, p.invalid(name, raw, "a size such as 64KiB or 2MB")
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
	return "", true, p.invalid(name, raw, "one of "+strings.Join(allowed, ", "))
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

func (p *Params) invalid(name, value, want string) error {
	return fmt.Errorf("%w: the %s parameter %q is not %s", iqkvs.ErrInvalidArgument, name, value, want)
}

// Unused returns the parameters nothing read, in a stable order.
func (p *Params) Unused() []string {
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
func (e *UnknownParamError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "iqkvs/dsn: %s: unknown parameter %q", e.Scheme, e.Name)
	if e.Suggestion != "" {
		fmt.Fprintf(&b, "; did you mean %q?", e.Suggestion)
	} else if len(e.Known) > 0 {
		fmt.Fprintf(&b, "; this driver accepts: %s", strings.Join(e.Known, ", "))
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
// It never panics, and its errors never contain the password: a connection
// string that fails to parse is about to be logged.
func Parse(raw string) (URL, error) {
	redacted := Redact(raw)

	// A connection string names a scheme and an authority. Without the "//",
	// "host:6379" parses as the scheme "host" with the opaque part "6379",
	// which is valid to the URL parser and is not what anybody meant.
	if !strings.Contains(raw, "://") {
		return URL{}, fmt.Errorf(
			"%w: %q is not a connection string; it needs a scheme, as in redis://%s",
			iqkvs.ErrInvalidArgument, redacted, redacted)
	}

	u, err := url.Parse(raw)
	if err != nil {
		return URL{}, fmt.Errorf("%w: cannot parse %q", iqkvs.ErrInvalidArgument, redacted)
	}
	if u.Scheme == "" {
		return URL{}, fmt.Errorf("%w: %q has no scheme", iqkvs.ErrInvalidArgument, redacted)
	}

	out := URL{
		Scheme: strings.ToLower(u.Scheme),
		Path:   u.Path,
		Raw:    redacted,
	}
	if u.User != nil {
		out.User = u.User.Username()
		out.Password, _ = u.User.Password()
	}
	// Several backends are addressed by a list of hosts, so the comma is part
	// of the authority rather than a parameter.
	if u.Host != "" {

		advance2, finish2 := sequtil.Pull(stringutil.
			SplitSeq(u.Host, ","))
		defer finish2()
		for {
			h, available2 := advance2()
			if !available2 {
				break
			}

			if h = strings.TrimSpace(h); h != "" {
				out.Hosts = append(out.Hosts, h)
			}

		}
		finish2(

		// A scheme with no authority, such as memory://readmostly, puts its
		// selector in the host position; one such as file:///var/lib puts it in the
		// path. Both are kept as given.
		)

	}

	out.Query = newParams(out.Scheme, u.Query())
	return out, nil
}

// Redact removes the password from a connection string.
//
// It works on the text rather than on a parsed URL, because the string most in
// need of redacting is the one that failed to parse: that is exactly when it is
// about to appear in an error message. A parser-based redaction returns such a
// string unchanged, which is how a password reaches a log.
func Redact(raw string) string {
	// The authority begins after "//" and ends at the last "@" before the next
	// "/", "?" or "#". Everything after the first ":" in it is the password.
	start := strings.Index(raw, "//")
	if start < 0 {
		return raw
	}
	rest := raw[start+2:]

	end := len(rest)
	for _, c := range []string{"/", "?", "#"} {
		if i := strings.Index(rest, c); i >= 0 && i < end {
			end = i
		}
	}
	authority := rest[:end]

	at := strings.LastIndex(authority, "@")
	if at < 0 {
		return raw
	}
	userinfo := authority[:at]
	colon := strings.Index(userinfo, ":")
	if colon < 0 {
		return raw
	}
	return raw[:start+2+colon+1] + "***" + raw[start+2+at:]
}

// Opener creates a store from a parsed connection string.
type Opener func(ctx context.Context, u URL) (iqkvs.Store, error)

// Registry maps schemes to drivers.
//
// It is a value, and a program may have several. That is what keeps two tests
// in one binary from interfering, and what keeps the set of available schemes
// from depending on which packages happened to be linked in.
type Registry struct {
	mu      sync.RWMutex
	openers map[string]Opener
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{openers: map[string]Opener{}} }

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
// `timeout` bounds every operation.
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
			msg += "; no drivers are registered, so import one's register package or register it explicitly"
		}
		return nil, fmt.Errorf("%w: %s", iqkvs.ErrUnsupported, msg)
	}

	// Read the shared parameters before the driver sees them, so it does not
	// report them as unknown.
	namespacePrefix, _ := u.Query.String("ns")
	timeout, hasTimeout, err := u.Query.Duration("timeout")
	if err != nil {
		return nil, err
	}

	store, err := open(ctx, u)
	if err != nil {
		return nil, err
	}

	if hasTimeout && timeout > 0 {
		store = iqkvs.WithTimeout(store, timeout)
	}
	if namespacePrefix != "" {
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
		return 0, true, p.invalid(name, raw, "an integer")
	}
	return v, true, nil
}
