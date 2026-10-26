// Package grammars_test holds the checks that every shipped connection-string
// grammar owes and that no module can make on its own.
//
// A grammar is generated per driver from that driver's own Config, and a driver
// module cannot see any other driver's. The development module can see all of
// them, which is why the cross-driver rules live here rather than in dsn, whose
// module may not import a driver at all.
package grammars_test

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/driver/etcd"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/memcached"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/null"
)

// shipped is every grammar this repository publishes, named so that a failure
// says which one.
//
// goredis is deliberately absent from the registry below and present here: it
// claims the same four schemes as redis, and a registry holding both is what
// Registry.Register refuses. The rule this file checks is about the grammar
// rather than about the registration, so it is checked over every grammar and
// the registration is checked over the set a program can actually have.
func shipped() map[string]dsn.Grammar {
	return map[string]dsn.Grammar{
		"redis":     redis.DSNGrammar(),
		"goredis":   goredis.DSNGrammar(),
		"memcached": memcached.DSNGrammar(),
		"etcd":      etcd.DSNGrammar(),
		"file":      file.DSNGrammar(),
		"memory":    memory.DSNGrammar(),
		"null":      null.DSNGrammar(),
	}
}

// secretValue is the credential the redaction is driven with. It is distinctive
// so that a failure can look for it, and it contains none of the characters a
// connection string gives a meaning to, so that finding it is not a parsing
// question.
const secretValue = "hunter2andthensome"

// TestEverySecretParameterIsOneRedactRemoves is the rule Param.Secret and
// Redact did not know about each other.
//
// dsngen emits Secret for a `secret` tag on a query parameter as readily as on
// @password, and Grammar.String renders "(never printed)" beside such a
// parameter. Redact removes userinfo and colon-to-at runs and has never heard
// of a grammar. Every shipped driver binds its credential to the URL userinfo,
// so no generated grammar carries Secret today and the gap is invisible; the
// first driver to add a ?tlskey= would have it printed in full in URL.Raw, in
// UnknownParamError.Error and in every log line carrying either.
//
// The check is written now, while it is cheap and vacuous, rather than after the
// driver that needs it.
func TestEverySecretParameterIsOneRedactRemoves(t *testing.T) {
	for name, g := range shipped() {
		for _, p := range g.Params {
			if !p.Secret {
				continue
			}
			t.Run(name+"/"+p.Name, func(t *testing.T) {
				raw := g.Schemes[0] + "://host/?" + p.Name + "=" + secretValue
				if redacted := dsn.Redact(raw); strings.Contains(redacted, secretValue) {
					t.Errorf("the %s grammar marks %q secret and Redact leaves it in the open: %s",
						name, p.Name, redacted)
				}
			})
		}
	}
}

// TestNoShippedGrammarCarriesASecretParameterToday records why the check above
// is currently vacuous, and fails on the day it stops being.
//
// It is the half that makes the pair worth having. A check that can never fail
// tells a reader nothing about whether it works, and this one says out loud that
// it has nothing to work on yet: when a driver adds a parameter carrying a
// credential, this test fails, its comment sends the reader to the one above,
// and the one above starts deciding something.
func TestNoShippedGrammarCarriesASecretParameterToday(t *testing.T) {
	for name, g := range shipped() {
		for _, p := range g.Params {
			if p.Secret {
				t.Errorf("the %s grammar now marks the parameter %q secret; "+
					"the check beside this one is no longer vacuous and this test's own expectation has to move",
					name, p.Name)
			}
		}
	}
}

// TestEveryRegisteredSchemeResolvesToItsOwnGrammar is what stops a registration
// and its grammar disagreeing.
//
// A driver registers under the schemes its grammar names, so a scheme that
// resolved to a grammar not naming it would be a driver answering to a string
// it does not document.
func TestEveryRegisteredSchemeResolvesToItsOwnGrammar(t *testing.T) {
	registry := populated(t)
	for _, scheme := range registry.Schemes() {
		g, ok := registry.Grammar(scheme)
		if !ok {
			t.Errorf("the scheme %q is registered and the registry has no grammar for it", scheme)
			continue
		}
		found := false
		for _, s := range g.Schemes {
			if strings.EqualFold(s, scheme) {
				found = true
			}
		}
		if !found {
			t.Errorf("the scheme %q resolves to a grammar naming %v", scheme, g.Schemes)
		}
	}
}

// TestGrammarsAreOnePerDriverRatherThanOnePerScheme, because a driver answering
// to four schemes registered one grammar naming all four and a tool printing it
// four times would be printing the same paragraph four times.
func TestGrammarsAreOnePerDriverRatherThanOnePerScheme(t *testing.T) {
	registry := populated(t)
	grammars := registry.Grammars()
	schemes := 0
	for _, g := range grammars {
		schemes += len(g.Schemes)
	}
	if len(grammars) >= schemes {
		t.Errorf("%d grammars over %d schemes, so nothing is shared and the deduplication decides nothing",
			len(grammars), schemes)
	}
	if got, want := schemes, len(registry.Schemes()); got != want {
		t.Errorf("the grammars name %d schemes and the registry holds %d", got, want)
	}
}

// TestASchemeRegisteredWithoutAGrammarReportsNone, because an empty grammar
// renders as a connection string taking no parameters, which is a different
// claim from "this driver did not say".
func TestASchemeRegisteredWithoutAGrammarReportsNone(t *testing.T) {
	registry := dsn.NewRegistry()
	registry.MustRegister("plain", file.OpenDSN)
	if _, ok := registry.Grammar("plain"); ok {
		t.Error("a scheme registered with no grammar reports one")
	}
}

// populated is a registry holding every driver a program can have at once.
//
// One of the two Redis drivers, because they claim the same four schemes and
// the second registration is refused: which of them answers redis:// inside a
// bundle is checkpoint 4.11's decision and this is not it.
func populated(t *testing.T) *dsn.Registry {
	t.Helper()
	registry := dsn.NewRegistry()
	registry.MustRegisterGrammar(redis.OpenDSN, redis.DSNGrammar())
	registry.MustRegisterGrammar(memcached.OpenDSN, memcached.DSNGrammar())
	registry.MustRegisterGrammar(etcd.OpenDSN, etcd.DSNGrammar())
	registry.MustRegisterGrammar(file.OpenDSN, file.DSNGrammar())
	registry.MustRegisterGrammar(memory.OpenDSN, memory.DSNGrammar())
	registry.MustRegisterGrammar(null.OpenDSN, null.DSNGrammar())
	return registry
}

// TestTheTwoRedisDriversStillCollide is the fact 4.11's bundle is built around,
// asserted here rather than assumed: they claim the same schemes, and a registry
// holding both refuses the second by name.
func TestTheTwoRedisDriversStillCollide(t *testing.T) {
	registry := dsn.NewRegistry()
	registry.MustRegisterGrammar(redis.OpenDSN, redis.DSNGrammar())
	err := registry.RegisterGrammar(goredis.OpenDSN, goredis.DSNGrammar())
	if err == nil {
		t.Fatal("both Redis drivers registered on one registry, so which one answers redis:// is an accident of order")
	}
	if !strings.Contains(err.Error(), "redis") {
		t.Errorf("the refusal does not name the scheme: %v", err)
	}
}
