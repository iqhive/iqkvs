package memcached

import (
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strconv"
	"testing"
)

// TestEveryProtocolThisDriverDeclaresIsOneTheSuitesRun decides that the four
// variants the suites drive are the values Config.Protocol actually accepts.
//
// The plan's condition for this driver is that conformance, the counter suite,
// the driver report and the mapping gate pass for every value of
// Config.Protocol. Every one of those ranges over [testProtocols], which returns
// [protocols], so what makes the condition mean anything is that [protocols] is
// the whole enumeration. Nothing else could decide that: a fifth constant added
// beside the four would be accepted by Config.Validate through the same list,
// so the list agreeing with itself is not evidence. This reads the constants out
// of the source, which is the one place the enumeration is written down.
//
// ProtocolDefault is not a fifth variant and is excluded by name here rather
// than by a rule about empty strings, because it is the one value that resolves
// to another; the case below decides that it resolves to one of the four.
func TestEveryProtocolThisDriverDeclaresIsOneTheSuitesRun(t *testing.T) {
	declared := declaredProtocols(t)
	if len(declared) == 0 {
		t.Fatal("no protocol constant was found in the source, so this check read the wrong file")
	}
	run := testProtocols()

	for _, protocol := range declared {
		if !slices.Contains(run, protocol) {
			t.Errorf("Config.Protocol accepts %q and no suite in this package drives it; the plan's condition is every value of Config.Protocol", protocol)
		}
	}
	for _, protocol := range run {
		if !slices.Contains(declared, protocol) {
			t.Errorf("the suites drive %q, which this driver declares no constant for", protocol)
		}
	}
}

// TestTheDefaultProtocolIsOneOfTheFour decides the value a caller who names none
// gets.
//
// A caller who leaves Config.Protocol empty is opening a store whose capability
// set is whatever this constant resolves to, so the resolution has to land on a
// variant the suites cover rather than on a value nothing runs.
func TestTheDefaultProtocolIsOneOfTheFour(t *testing.T) {
	resolved := ProtocolDefault.resolve()
	if !slices.Contains(testProtocols(), resolved) {
		t.Fatalf("a caller who names no protocol gets %q, which is not one of the variants the suites drive", resolved)
	}
	if resolved != ProtocolMeta {
		t.Errorf("the default resolves to %q; the documentation, the example and the memcached protocol choice all say the meta protocol, and a default that moved without them would be a capability set changing under a caller who chose nothing", resolved)
	}
}

// declaredProtocols reads the Protocol constants out of the package source.
//
// The values are what a connection string spells and what Config.Validate
// compares against, so they are read as the literals they are declared with
// rather than through the package's own list, which is the list under test.
func declaredProtocols(t *testing.T) []Protocol {
	t.Helper()
	const file = "config.go"

	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
	if err != nil {
		t.Fatalf("parsing %s: %v", file, err)
	}

	var out []Protocol
	for _, decl := range parsed.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || group.Tok != token.CONST {
			continue
		}
		for _, spec := range group.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			name, ok := value.Type.(*ast.Ident)
			if !ok || name.Name != "Protocol" {
				continue
			}
			for i, ident := range value.Names {
				if ident.Name == "ProtocolDefault" || i >= len(value.Values) {
					continue
				}
				literal, ok := value.Values[i].(*ast.BasicLit)
				if !ok || literal.Kind != token.STRING {
					t.Fatalf("%s is declared with something other than a string literal, which this check cannot read", ident.Name)
				}
				text, err := strconv.Unquote(literal.Value)
				if err != nil {
					t.Fatalf("the value of %s is not a quoted string: %v", ident.Name, err)
				}
				out = append(out, Protocol(text))
			}
		}
	}
	return out
}
