package dsn_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/memory"
)

func TestParse(t *testing.T) {
	u, err := dsn.Parse("redis://user:secret@host1:6379,host2:6379/0?pool=64&tls=true")
	if err != nil {
		t.Fatal(err)
	}
	if u.Scheme != "redis" {
		t.Errorf("Scheme = %q", u.Scheme)
	}
	if len(u.Hosts) != 2 || u.Hosts[0] != "host1:6379" || u.Hosts[1] != "host2:6379" {
		t.Errorf("Hosts = %v; a comma-separated authority is one address list, not a parameter", u.Hosts)
	}
	if u.User != "user" || u.Password != "secret" {
		// The username is quoted and the password is not. A message that
		// quotes what a parser took out of a userinfo is a message that puts a
		// password in a test log, and a test log is read by more people than a
		// production log; the connection string above is the whole input, so a
		// reader needs only to know which half came out wrong.
		t.Errorf("the userinfo parsed as the user %q and a password of %d bytes, and the connection string above holds the user \"user\" and a password of %d bytes",
			u.User, len(u.Password), len("secret"))
	}
	if u.Path != "/0" {
		t.Errorf("Path = %q", u.Path)
	}
}

// A connection string that fails to parse is about to be logged.
func TestParseNeverRevealsThePassword(t *testing.T) {
	const password = "hunter2-and-then-some"
	u, err := dsn.Parse("redis://user:" + password + "@host:6379")
	if err != nil {
		t.Fatal(err)
	}
	// The rendering is described and never quoted. The first of these fires
	// exactly when it carries the password, and the second fires when the
	// username has gone, which does not prove the password went with it.
	if rendered := u.String(); strings.Contains(rendered, password) {
		t.Errorf("the redacted form carries the %d-byte password, in a rendering of %d bytes that is not printed here", len(password), len(rendered))
	}
	if rendered := u.String(); !strings.Contains(rendered, "user") {
		t.Errorf("redaction removed the username too, out of a rendering of %d bytes that is not printed here", len(rendered))
	}

	_, err = dsn.Parse("://user:" + password + "@host")
	if err != nil && strings.Contains(err.Error(), password) {
		t.Errorf("a parse error carries the %d-byte password, in a message of %d bytes that is not printed here", len(password), len(err.Error()))
	}
}

func TestParseRejectsAStringWithNoScheme(t *testing.T) {
	if _, err := dsn.Parse("host:6379"); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("err = %v", err)
	}
}

// The rule that distinguishes this parser: a misspelling fails rather than
// silently using the default.
func TestUnknownParametersAreErrors(t *testing.T) {
	u, err := dsn.Parse("redis://host?shards=256&shrads=128")
	if err != nil {
		t.Fatal(err)
	}

	// The driver reads what it knows about.
	if _, _, err := u.Query.Int("shards"); err != nil {
		t.Fatal(err)
	}

	err = u.Query.CheckUnused()
	if err == nil {
		t.Fatal("a misspelled parameter was accepted; it would have used the default silently")
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("err = %v", err)
	}
	if !strings.Contains(err.Error(), "shrads") {
		t.Errorf("the error does not name the parameter: %v", err)
	}
	// And says what was probably meant, since a transposition is the commonest
	// way a name is mistyped.
	if !strings.Contains(err.Error(), `did you mean "shards"`) {
		t.Errorf("the error does not suggest the intended parameter: %v", err)
	}
}

func TestSuggestions(t *testing.T) {
	candidates := []string{"shards", "timeout", "pool", "max_value", "protocol"}
	for input, want := range map[string]string{
		"shrads":   "shards",  // transposed
		"shard":    "shards",  // missing letter
		"shardss":  "shards",  // extra letter
		"timeuot":  "timeout", // transposed
		"maxvalue": "max_value",
		"MaxValue": "max_value",
		"POOL":     "pool",
		"nonsense": "", // nothing close enough is worth offering
		"":         "",
	} {
		if got := dsn.Suggest(input, candidates); got != want {
			t.Errorf("Suggest(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestParameterTypes(t *testing.T) {
	u, err := dsn.Parse("x://h?n=42&d=250ms&b=yes&b2=off&bare&size=64KiB&pick=meta&list=a,b,c")
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query

	if n, ok, err := q.Int("n"); err != nil || !ok || n != 42 {
		t.Errorf("Int = %v %v %v", n, ok, err)
	}
	if d, ok, err := q.Duration("d"); err != nil || !ok || d != 250*time.Millisecond {
		t.Errorf("Duration = %v %v %v", d, ok, err)
	}
	// The spellings people actually write.
	for name, want := range map[string]bool{"b": true, "b2": false, "bare": true} {
		if v, ok, err := q.Bool(name); err != nil || !ok || v != want {
			t.Errorf("Bool(%q) = %v %v %v, want %v", name, v, ok, err, want)
		}
	}
	if size, ok, err := q.Size("size"); err != nil || !ok || size != 64*1024 {
		t.Errorf("Size = %v %v %v", size, ok, err)
	}
	if v, ok, err := q.Enum("pick", "text", "binary", "meta"); err != nil || !ok || v != "meta" {
		t.Errorf("Enum = %v %v %v", v, ok, err)
	}
	if v, ok := q.List("list"); !ok || len(v) != 3 || v[2] != "c" {
		t.Errorf("List = %v %v", v, ok)
	}
	if err := q.CheckUnused(); err != nil {
		t.Errorf("everything was read but CheckUnused reported %v", err)
	}
}

func TestMalformedParameterValues(t *testing.T) {
	u, err := dsn.Parse("x://h?n=abc&d=soon&b=perhaps&size=lots&pick=nonsense")
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query

	if _, _, err := q.Int("n"); err == nil {
		t.Error("a non-numeric integer was accepted")
	}
	if _, _, err := q.Duration("d"); err == nil {
		t.Error("a non-duration was accepted")
	}
	if _, _, err := q.Bool("b"); err == nil {
		t.Error("a non-boolean was accepted")
	}
	if _, _, err := q.Size("size"); err == nil {
		t.Error("a non-size was accepted")
	}
	if _, _, err := q.Enum("pick", "a", "b"); err == nil {
		t.Error("a value outside the permitted set was accepted")
	}
	// And every message says what was wanted, since the caller has to fix it.
	_, _, err = q.Duration("d")
	if !strings.Contains(err.Error(), "100ms") {
		t.Errorf("the error does not show the expected form: %v", err)
	}
}

func TestParseSize(t *testing.T) {
	for input, want := range map[string]int64{
		"1024": 1024, "1KiB": 1024, "1MiB": 1 << 20, "2GiB": 2 << 30,
		"1KB": 1000, "1MB": 1000000, "1B": 1, "1M": 1 << 20,
	} {
		got, err := dsn.ParseSize(input)
		if err != nil || got != want {
			t.Errorf("ParseSize(%q) = %d, %v; want %d", input, got, err, want)
		}
	}
	for _, bad := range []string{"", "lots", "1XB", "-"} {
		if _, err := dsn.ParseSize(bad); err == nil {
			t.Errorf("ParseSize(%q) was accepted", bad)
		}
	}
}

func TestRegistry(t *testing.T) {
	r := dsn.NewRegistry()
	ctx := t.Context()

	opener := func(_ context.Context, u dsn.URL) (iqkvs.Store, error) {
		if err := u.Query.CheckUnused(); err != nil {
			return nil, err
		}
		return memory.NewBalanced(memory.Config{}), nil
	}
	if err := r.Register("test", opener); err != nil {
		t.Fatal(err)
	}

	// Registering twice is an error: whichever won would depend on
	// initialisation order.
	if err := r.Register("test", opener); err == nil {
		t.Error("a scheme was registered twice")
	}
	if err := r.Register("", opener); err == nil {
		t.Error("an empty scheme was registered")
	}
	if err := r.Register("nil", nil); err == nil {
		t.Error("a nil opener was registered")
	}

	store, err := r.Open(ctx, "test://host")
	if err != nil {
		t.Fatal(err)
	}
	if err := iqkvs.Close(store); err != nil {
		t.Fatal(err)
	}
}

func TestOpenUnknownSchemeNamesWhatIsAvailable(t *testing.T) {
	r := dsn.NewRegistry()
	r.MustRegister("memory", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return memory.NewBalanced(memory.Config{}), nil
	})

	_, err := r.Open(t.Context(), "memroy://x")
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(err.Error(), `did you mean "memory"`) {
		t.Errorf("the error does not suggest the intended scheme: %v", err)
	}

	empty := dsn.NewRegistry()
	_, err = empty.Open(t.Context(), "anything://x")
	if err == nil || !strings.Contains(err.Error(), "no drivers are registered") {
		t.Errorf("an empty registry gave %v", err)
	}
}

// Two parameters mean the same thing for every backend, so the registry
// handles them rather than each driver implementing them differently.
func TestSharedParametersAreAppliedByTheRegistry(t *testing.T) {
	r := dsn.NewRegistry()
	r.MustRegister("mem", func(_ context.Context, u dsn.URL) (iqkvs.Store, error) {
		// The driver must not see the shared parameters as unknown.
		if err := u.Query.CheckUnused(); err != nil {
			return nil, err
		}
		return memory.NewBalanced(memory.Config{}), nil
	})

	ctx := t.Context()
	store, err := r.Open(ctx, "mem://local?ns=tenant-a&timeout=2s")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = iqkvs.Close(store) }()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	value, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(value) != "v" {
		t.Errorf("the wrapped store misbehaves: %q found=%v err=%v", value, found, err)
	}

	d := iqkvs.Inspect(store)
	if !strings.Contains(d.Implementation, "namespace") {
		t.Errorf("the namespace wrapper was not applied: %s", d.Implementation)
	}
	if !strings.Contains(d.Implementation, "timeout") {
		t.Errorf("the timeout wrapper was not applied: %s", d.Implementation)
	}
}

func FuzzParseNeverPanics(f *testing.F) {
	for _, seed := range []string{
		"", "redis://host", "redis://u:p@h:1,h2:2/0?a=b",
		"://", "x://%zz", "memory://readmostly?entries=1000000",
		"file:///var/lib/app?sync=true",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			// An error must never carry the password of the string it is
			// about. Where the password is has to be worked out the way the
			// string is shaped, and three earlier readings of it were each
			// wrong about a different input the fuzzer then found.
			//
			// The authority begins after "://" where there is a scheme and at
			// the start of the string where there is none, because a string
			// with no scheme is not a URL and the whole of it may be
			// userinfo. Reading across the scheme's own colon calls "//00000"
			// a password in "0://00000@", which has none. The userinfo is what
			// precedes the first "@" of that authority, and the password is
			// what follows the last colon of the userinfo. A string with no
			// colon there carries no password.
			//
			// The error is searched for the password in the position a
			// password occupies rather than for its bare text, because
			// redaction leaves the username alone and a username that happens
			// to equal the password is not a leak.
			authority := raw
			if _, after, ok := strings.Cut(raw, "://"); ok {
				authority = after
			}
			if at := strings.Index(authority, "@"); at > 0 {
				userinfo := authority[:at]
				if colon := strings.LastIndex(userinfo, ":"); colon >= 0 && colon+1 < len(userinfo) {
					secret := userinfo[colon+1:]
					if len(secret) > 6 && strings.Contains(err.Error(), ":"+secret+"@") {
						t.Fatalf("the parse error contains what may be a password")
					}
				}
			}
			return
		}
		// Reading every parameter must never panic, whatever they contain.
		for _, name := range []string{"a", "b", "n", "d", "size", "list"} {
			_, _ = u.Query.String(name)
			_, _, _ = u.Query.Bool(name)
			_, _, _ = u.Query.Int(name)
			_, _, _ = u.Query.Duration(name)
			_, _, _ = u.Query.Size(name)
			_, _, _ = u.Query.Enum(name, "x", "y")
			_, _ = u.Query.List(name)
		}
		_ = u.Query.CheckUnused()
		_ = u.String()
	})
}

// A filesystem driver's directory is the reason the leading slash is kept.
func TestPathIsPreservedExactly(t *testing.T) {
	u, err := dsn.Parse("file:///var/lib/app/kv")
	if err != nil {
		t.Fatal(err)
	}
	if u.Path != "/var/lib/app/kv" {
		t.Errorf("Path = %q; an absolute path became a relative one", u.Path)
	}

	relative, err := dsn.Parse("file://./data")
	if err != nil {
		t.Fatal(err)
	}
	// Here "." is the authority, so the path is what follows it.
	if relative.Path != "/data" {
		t.Errorf("Path = %q", relative.Path)
	}
}

func TestPathSegments(t *testing.T) {
	for _, c := range []struct {
		raw  string
		want []string
	}{
		{"redis://h:6379/0", []string{"0"}},
		{"example://host/first/second", []string{"first", "second"}},
		{"file:///var//lib/kv/", []string{"var", "lib", "kv"}},
		{"memory://readmostly", nil},
	} {
		u, err := dsn.Parse(c.raw)
		if err != nil {
			t.Fatalf("%s: %v", c.raw, err)
		}
		got := u.PathSegments()
		if len(got) != len(c.want) {
			t.Errorf("%s: PathSegments = %v, want %v", c.raw, got, c.want)
			continue
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("%s: PathSegments = %v, want %v", c.raw, got, c.want)
				break
			}
		}
	}
}

// A byte limit does not fit in an int on a 32-bit build, and a limit that
// truncates is one nobody configured.
func TestInt64KeepsItsRange(t *testing.T) {
	u, err := dsn.Parse("x://h?big=9223372036854775807&bad=x")
	if err != nil {
		t.Fatal(err)
	}
	v, ok, err := u.Query.Int64("big")
	if err != nil || !ok || v != 9223372036854775807 {
		t.Errorf("Int64 = %d, %v, %v", v, ok, err)
	}
	if _, _, err := u.Query.Int64("bad"); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a non-numeric value gave %v", err)
	}
	if _, ok, err := u.Query.Int64("absent"); ok || err != nil {
		t.Errorf("an absent parameter gave %v, %v", ok, err)
	}
}

func TestGrammarRendersWhatItBinds(t *testing.T) {
	g := dsn.Grammar{
		Schemes:  []string{"redis", "rediss"},
		Host:     "Addrs",
		User:     "Username",
		Password: "Password",
		Params: []dsn.Param{
			{Name: "pool", Kind: dsn.KindInt, Doc: "Pool is the connection count"},
			{Name: "mode", Kind: dsn.KindEnum, Values: []string{"a", "b"}},
			{Name: "token", Kind: dsn.KindString, Secret: true},
		},
	}

	syntax := g.Syntax()
	for _, want := range []string{"redis|rediss://", "[user[:password]@]", "host[,host...]", "pool=", "mode=", "token="} {
		if !strings.Contains(syntax, want) {
			t.Errorf("Syntax() = %q, missing %q", syntax, want)
		}
	}
	if strings.Contains(syntax, "/path") {
		t.Errorf("Syntax() shows a path the grammar binds nothing to: %q", syntax)
	}

	full := g.String()
	if !strings.Contains(full, "a|b") {
		t.Errorf("String() does not list the enum values:\n%s", full)
	}
	if !strings.Contains(full, "never printed") {
		t.Errorf("String() does not mark the secret:\n%s", full)
	}
}

func TestRedactLeavesEverythingElseAlone(t *testing.T) {
	for _, c := range []struct{ raw, want string }{
		{"redis://user:secret@host:6379/0", "redis://user:***@host:6379/0"},
		{"redis://host:6379", "redis://host:6379"},
		// A userinfo with no password is removed whole, because a scheme may
		// read it as the credential: NATS reads nats://token@host as a token.
		// TestALoneUserinfoIsRedacted is where the rule is argued.
		{"redis://user@host:6379", "redis://***@host:6379"},
		// The string that most needs redacting is the one that failed to
		// parse, because that is when it goes into an error message.
		{"redis://user:secret@host:99999999/?x", "redis://user:***@host:99999999/?x"},
		{"not a url at all", "not a url at all"},
		// A password with an at sign in it, which is where the userinfo's own
		// boundary rule differs from a scan: the userinfo runs to the last at
		// sign of the authority and not the first.
		{"redis://user:pa@ss@host:6379", "redis://user:***@host:6379"},
		// The same string with no scheme, which is how a backend's endpoint
		// list is written: etcd takes a bare authority. A rule that needed the
		// scheme to find the authority left "ss@host" in the rendered endpoint,
		// which is the tail of the password.
		{"user:pa@ss@host:2379", "user:***@host:2379"},
		{"user:secret@host:2379", "user:***@host:2379"},
		// The relative reference of the URL grammar, which names an authority
		// and no scheme.
		{"//user:pa@ss@host:2379", "//user:***@host:2379"},
		// A bare host list has no userinfo and keeps every character, because
		// an address is what a reader of a startup log is looking for.
		{"host:2379,host2:2379", "host:2379,host2:2379"},
		// An authority with no userinfo falls through to the scan, and the
		// scan has no boundary: a colon in the authority and an at sign in the
		// path read as a credential and the span between them goes. That is the
		// direction to err in for text about to be logged, and it is pinned
		// here so that a reader who meets it in an error message knows it was
		// decided rather than overlooked.
		{"redis://host:6379/a@b", "redis://host:***@b"},
	} {
		if got := dsn.Redact(c.raw); got != c.want {
			t.Errorf("Redact(%q) = %q, want %q", c.raw, got, c.want)
		}
	}
}

// TestALoneUserinfoIsRedacted is the rule for a userinfo with no password in
// it: the whole of it is removed, wherever it appears.
//
// Redact used to keep it, on the reading that the part before a colon is a user
// name and a user name is not a secret. That is true of most schemes and not of
// all of them: the NATS client reads nats://token@host as a token, which is the
// whole credential, so URL.String, every error that quotes a connection string
// and every tool that prints one, cmd/iqkvsctl among them, printed a NATS token
// in full. Redact works on text and cannot know which scheme will read the
// userinfo which way, so it takes the conservative reading for every scheme. A
// user name with a password still keeps the user name, because there the
// password is the credential and the user name is what a reader needs to tell
// two configurations apart.
func TestALoneUserinfoIsRedacted(t *testing.T) {
	const token = "s3cr3t-nats-token"
	for i, c := range []struct{ raw, want string }{
		{"nats://" + token + "@nats.example:4222/config", "nats://***@nats.example:4222/config"},
		{"natss://" + token + "@a:4222,b:4222/config?name=x", "natss://***@a:4222,b:4222/config?name=x"},
		// With no scheme, which is how a server list is written.
		{token + "@nats.example:4222", "***@nats.example:4222"},
		{"//" + token + "@nats.example:4222", "//***@nats.example:4222"},
		// A token with an at sign in it runs to the last one of the authority.
		{"nats://tok@en@host:4222", "nats://***@host:4222"},
		// An empty userinfo has nothing to remove.
		{"redis://@host:6379", "redis://@host:6379"},
	} {
		// Described rather than quoted, because what came back may be the
		// token, and a test log is read by more people than a production log.
		if got := dsn.Redact(c.raw); got != c.want {
			t.Errorf("case %d: the redaction is %d bytes and is not the %d-byte %q expected; it still carries the token: %v",
				i, len(got), len(c.want), c.want, strings.Contains(got, token))
		}
	}

	u, err := dsn.Parse("nats://" + token + "@nats.example:4222/config")
	if err != nil {
		t.Fatal(err)
	}
	for what, text := range map[string]string{
		"URL.String": u.String(),
		"%v":         fmt.Sprintf("%v", u),
		"%#v":        fmt.Sprintf("%#v", u),
	} {
		if strings.Contains(text, token) {
			t.Errorf("%s carries the %d-byte token in a rendering of %d bytes that is not printed here", what, len(token), len(text))
		}
	}
	if _, err := dsn.Parse("://" + token + "@host"); err != nil && strings.Contains(err.Error(), token) {
		t.Errorf("a parse error carries the %d-byte token, in a message of %d bytes that is not printed here", len(token), len(err.Error()))
	}
}

func TestParseEndpointList(t *testing.T) {
	tests := []struct {
		name  string
		raw   string
		hosts []string
	}{
		{"bracketed IPv6", "etcd://[::1]:2379,[::2]:2380/app", []string{"[::1]:2379", "[::2]:2380"}},
		{"mixed endpoints", "etcd://u:secret@localhost:2379,[::1]:2379/app?key=a,b", []string{"localhost:2379", "[::1]:2379"}},
		{"escaped zone", "etcd://[fe80::1%25eth0]:2379,other:2379/app", []string{"[fe80::1%eth0]:2379", "other:2379"}},
		{"comma in credentials", "etcd://one,two:secret@localhost:2379/app", []string{"localhost:2379"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, err := dsn.Parse(tt.raw)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(u.Hosts, tt.hosts) || u.Path != "/app" {
				t.Fatalf("hosts %q, path %q", u.Hosts, u.Path)
			}
			if strings.Contains(tt.raw, "secret") && (u.Password != "secret" || strings.Contains(u.String(), "secret")) {
				t.Fatal("credential parsing or redaction failed")
			}
			if strings.Contains(tt.raw, "?") {
				if value, ok := u.Query.String("key"); !ok || value != "a,b" {
					t.Fatal("lost query parameter")
				}
			}
		})
	}
	for _, raw := range []string{"etcd://u:secret@one:bad,two:2379/app", "etcd://u:secret@one:2379,two:bad/app", "etcd://u:secret@[::1],[:broken/app"} {
		_, err := dsn.Parse(raw)
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("malformed endpoint list must return a redacted error")
		}
	}
}

// The query parser drops a pair it cannot read, so a namespace written with a
// reserved character in it opened the whole backend and said nothing.
func TestAQueryThatCannotBeReadIsAnError(t *testing.T) {
	const value = "tenant-b-value"
	for _, query := range []string{
		"ns=" + value + ";x",
		"ns=" + value + "%zz",
		"ns=" + value + "%",
		"a=1&ns=" + value + ";x&b=2",
		"NS=" + value + "&ns=other",
		"ns=" + value + "&Timeout=1s&timeout=2s",
	} {
		_, err := dsn.Parse("mem://host?" + query)
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the query %q returned %v, want ErrInvalidArgument", query, err)
			continue
		}
		if strings.Contains(err.Error(), value) {
			t.Errorf("the error for the query %q quotes the value", query)
		}
	}
}

func TestAnUnusableSharedParameterIsRefusedBeforeTheDriverOpens(t *testing.T) {
	opened := false
	r := dsn.NewRegistry()
	r.MustRegister("mem", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		opened = true
		return memory.NewBalanced(memory.Config{}), nil
	})
	for _, query := range []string{"ns=", "ns", "timeout=0s", "timeout=-5s", "timeout="} {
		store, err := r.Open(t.Context(), "mem://host?"+query)
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%q returned %v, want ErrInvalidArgument", query, err)
		}
		if err == nil {
			_ = iqkvs.Close(store)
		}
	}
	if opened {
		t.Error("the driver was opened for a connection string that is refused")
	}
}

func TestAMalformedParameterValueIsNotQuoted(t *testing.T) {
	const value = "s3cr3t-value"
	u, err := dsn.Parse("x://h?p=" + value)
	if err != nil {
		t.Fatal(err)
	}
	_, _, boolErr := u.Query.Bool("p")
	_, _, intErr := u.Query.Int("p")
	_, _, int64Err := u.Query.Int64("p")
	_, _, durationErr := u.Query.Duration("p")
	_, _, sizeErr := u.Query.Size("p")
	_, _, enumErr := u.Query.Enum("p", "a", "b")
	for what, err := range map[string]error{
		"Bool": boolErr, "Int": intErr, "Int64": int64Err,
		"Duration": durationErr, "Size": sizeErr, "Enum": enumErr,
	} {
		if err == nil || strings.Contains(err.Error(), value) {
			t.Errorf("%s must fail without quoting the value", what)
		}
	}
}

// Each of these is refused with a userinfo whose end is ambiguous: an at sign
// in the password, a token with no colon, no scheme, or a reserved character
// that ends the authority early.
func TestParseErrorsCarryNoPartOfTheUserinfo(t *testing.T) {
	for i, raw := range []string{
		"us3rname:p@ssw0rdTail@etcd.example:2379",
		"s3cr3tToken@nats.example:4222",
		"redis://us3rname:p@ssw0rdTail@host:badport",
		"nats://s3cr3tToken@host:badport",
		"redis://us3rname:pa/ssw0rdTail@host:6379",
		"redis://us3rname:pa?ssw0rdTail@host:6379",
		"redis://us3rname:pa#ssw0rdTail@host:6379",
		"redis://us3rname:%zzssw0rdTail@host:6379",
		"://us3rname:ssw0rdTail@host",
		"redis://us3rname:ssw0rdTail@host?ns=a;b",
	} {
		_, err := dsn.Parse(raw)
		if err == nil {
			t.Errorf("case %d was accepted, so it proves nothing about the error", i)
			continue
		}
		for _, part := range []string{"us3rname", "ssw0rdTail", "s3cr3tToken"} {
			if strings.Contains(err.Error(), part) {
				t.Errorf("case %d: the error carries part of the userinfo", i)
			}
		}
	}
}

// An unescaped "?" in a token ends the authority, so the rest of the token
// arrives as a parameter name and the message names the parameter.
func TestAnUnknownParameterErrorCarriesNoCredentialTail(t *testing.T) {
	u, err := dsn.Parse("nats://tok?ssw0rdTail@host")
	if err != nil {
		t.Fatal(err)
	}
	err = u.Query.CheckUnused()
	if err == nil || strings.Contains(strings.ToLower(err.Error()), "ssw0rdtail") {
		t.Error("the error must be reported without the tail of the token")
	}
}
