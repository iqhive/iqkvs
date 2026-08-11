package bigtable

import (
	"errors"
	"regexp"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// FuzzBigtableLocation holds the three ways a table and its columns reach this
// driver to refusing what they cannot use with ErrInvalidArgument and never
// panicking: the incumbent's location string, a connection string, and a
// configuration's family and qualifier names. And it holds the one piece of
// escaping the driver does, the quoting of a family and a qualifier into the
// regular-expression filters every read uses, to matching the name exactly
// and nothing else.
//
// A prefix is not in it because a prefix is never escaped: a scan's prefix is
// a row range, which matches bytes rather than a pattern.
func FuzzBigtableLocation(f *testing.F) {
	for _, seed := range []struct{ loc, family, qualifier string }{
		{"my-project/my-instance/sessions", "cfn", "cn"},
		{"example.com:proj/inst/t_1", "vals", "c.n"},
		{"p/i/t", "cfn", "a+b*c?"},
		{"p/i", "cfn", "cn"},
		{"p//t", "", ""},
		{"p/i/t/x", "bad family", "q"},
		{"", "cfn", "(cn|ctr)"},
		{"p/i/t", "cfn", "\\Q\\E"},
	} {
		f.Add(seed.loc, seed.family, seed.qualifier)
	}
	f.Fuzz(func(t *testing.T, loc, family, qualifier string) {
		parsed, err := ParseLocation(loc)
		switch {
		case err != nil:
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a location refused with something other than ErrInvalidArgument: %v", err)
			}
		default:
			if parsed.String() != loc {
				t.Fatalf("a location did not survive its own String: %q became %q", loc, parsed.String())
			}
		}

		if u, err := dsn.Parse("bigtable://" + loc + "?family=" + family); err == nil {
			if _, err := ConfigFromDSN(u); err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a connection string refused with something other than ErrInvalidArgument: %v", err)
			}
		}

		cfg := Config{Project: "p", Instance: "i", Table: "t", Family: family, Qualifier: qualifier}
		if err := cfg.Validate(); err != nil {
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a configuration refused with something other than ErrInvalidArgument: %v", err)
			}
			return
		}
		// Accepted, so the names are what a filter will quote. The server
		// matches the whole name, as bttest does, which is what the
		// anchors here stand for.
		for _, name := range []string{cfg.normalise().Family, cfg.normalise().Qualifier} {
			re, err := regexp.Compile("^(?:" + regexp.QuoteMeta(name) + ")$")
			if err != nil {
				t.Fatalf("the quoted name %q does not compile: %v", name, err)
			}
			if !re.MatchString(name) {
				t.Fatalf("the quoted name %q does not match itself", name)
			}
			for _, other := range []string{name + "x", "x" + name, name[:len(name)-1], name + "\n"} {
				if other != name && re.MatchString(other) {
					t.Fatalf("the quoted name %q matches %q", name, other)
				}
			}
			if len(name) > 1 {
				swapped := []byte(name)
				swapped[0], swapped[len(swapped)-1] = swapped[len(swapped)-1], swapped[0]
				if string(swapped) != name && re.MatchString(string(swapped)) {
					t.Fatalf("the quoted name %q matches %q", name, swapped)
				}
			}
		}
	})
}
