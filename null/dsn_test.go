package null_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/null"
)

// The whole of the grammar is the scheme, and a string carrying anything else
// is refused by name: a program that turned its cache off by editing a
// connection string should hear about a host or a parameter it thought this
// store would read.
func TestOpenDSNAcceptsTheSchemeAndNothingElse(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	for _, raw := range []string{"null://", "null:///"} {
		u, err := dsn.Parse(raw)
		if err != nil {
			t.Fatalf("%s: %v", raw, err)
		}
		s, err := null.OpenDSN(ctx, u)
		if err != nil {
			t.Fatalf("%s was refused: %v", raw, err)
		}
		if got := iqkvs.Inspect(s).Driver; got != "null" {
			t.Errorf("%s opened a %q store", raw, got)
		}
	}

	for raw, why := range map[string]string{
		"null://localhost":     "address",
		"null:///var/cache":    "path",
		"null://user:secret@/": "authenticates",
		"null://?ttl=1s":       "ttl",
	} {
		u, err := dsn.Parse(raw)
		if err != nil {
			t.Fatalf("%s: %v", raw, err)
		}
		s, err := null.OpenDSN(ctx, u)
		if err == nil {
			t.Errorf("%s was accepted as %v", raw, s)
			continue
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: the refusal is not an invalid argument: %v", raw, err)
		}
		if !strings.Contains(err.Error(), why) {
			t.Errorf("%s: the refusal does not say what was wrong (%q): %v", raw, why, err)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: the refusal prints the password", raw)
		}
	}
}

// The grammar has a scheme and no parameters, which is what OpenDSN accepts.
func TestTheGrammarIsTheSchemeAlone(t *testing.T) {
	g := null.DSNGrammar()
	if len(g.Schemes) != 1 || g.Schemes[0] != null.Scheme {
		t.Errorf("the grammar's schemes are %v, want [%s]", g.Schemes, null.Scheme)
	}
	if len(g.Params) != 0 {
		t.Errorf("the grammar lists %d parameters for a store that reads none", len(g.Params))
	}
}
