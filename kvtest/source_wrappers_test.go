package kvtest

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// writeTree writes files under a fresh directory, creating the directories
// their paths name.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// wrapperTree is a repository in miniature: a root module that declares the
// store interface under the real import path, a nested module that imports it
// under another name, and one function for each way a function can be or fail
// to be a wrapper constructor.
func wrapperTree(t *testing.T) string {
	t.Helper()
	return writeTree(t, map[string]string{
		"go.work": "go 1.26.0\n\nuse (\n\t.\n\t./nested\n)\n",
		"go.mod":  "module github.com/iqhive/iqkvs\n\ngo 1.26.0\n",
		"store.go": `package iqkvs

import "context"

type Store interface{ Get(key string) ([]byte, bool, error) }

type ManagedStore interface {
	Store
	Close() error
}

type Descriptor struct{}

type Inspector interface{ Descriptor() Descriptor }

type Described interface {
	Store
	Inspector
}

type Wrapped struct{ inner Store }

func (w *Wrapped) Descriptor() Descriptor { return Descriptor{} }

type Typed[T any] struct{ inner Store }

func (t *Typed[T]) Descriptor() Descriptor { return Descriptor{} }

// Reported: the plain case.
func Wrap(inner Store) *Wrapped { return &Wrapped{inner} }

// Reported: the first result is the store and the second an error.
func WrapOrFail(inner Store, n int) (*Wrapped, error) { return &Wrapped{inner}, nil }

// Reported: a generic result, whose method is declared on the generic type.
func MakeTyped[T any](inner Store, zero T) *Typed[T] { return &Typed[T]{inner} }

// Reported: an interface whose Descriptor comes from an interface it embeds.
func Describe(inner Store) Described { return nil }

// Not reported: the result is a descriptor, which has no Descriptor method.
func Inspect(store Store) Descriptor { return Descriptor{} }

// Not reported: a driver's shape, which takes a context first.
func Open(ctx context.Context, name string) (*Wrapped, error) { return nil, nil }

// Not reported: unexported.
func wrapQuietly(inner Store) *Wrapped { return &Wrapped{inner} }

// Not reported: a method.
func (w *Wrapped) Rewrap(inner Store) *Wrapped { return &Wrapped{inner} }

// Not reported: the result is an error.
func Close(store Store) error { return nil }
`,
		"store_test.go": `package iqkvs

func WrapInATest(inner Store) *Wrapped { return &Wrapped{inner} }
`,
		"testdata/fixture/fixture.go": `package fixture

import "github.com/iqhive/iqkvs"

func Wrap(inner iqkvs.Store) *iqkvs.Wrapped { return nil }
`,
		"cmd/tool/main.go": `package main

import "github.com/iqhive/iqkvs"

func Wrap(inner iqkvs.Store) *iqkvs.Wrapped { return nil }

func main() {}
`,
		"gen/linux.go": `//go:build linux

package gen

import "github.com/iqhive/iqkvs"

// Reported: a constraint that excludes the file from some builds and not from
// others is not a file the build never compiles, and a wrapper compiled on one
// platform is still a wrapper.
func WrapOnLinux(inner iqkvs.Store) *iqkvs.Wrapped { return nil }
`,
		"gen/gen.go": `package gen

import "github.com/iqhive/iqkvs"

// Reported, although a generator excluded from the build sorts after it and
// declares package main.
func Rewrap(inner iqkvs.Store) *iqkvs.Wrapped { return nil }
`,
		"gen/zz_ignored.go": `//go:build ignore

package gen

import "github.com/iqhive/iqkvs"

// Not reported: the build never compiles this file, so nothing can call this
// and a row for it could not exist. It declares the package rather than main,
// which is the case the package-clause rule below does not cover.
func WrapIgnored(inner iqkvs.Store) *iqkvs.Wrapped { return nil }
`,
		"gen/zz_generate.go": `//go:build ignore

package main

import "github.com/iqhive/iqkvs"

func Wrap(inner iqkvs.Store) *iqkvs.Wrapped { return nil }

func main() {}
`,
		"nested/go.mod": "module github.com/iqhive/iqkvs/nested\n\ngo 1.26.0\n",
		"nested/composite.go": `package composite

import (
	kv "github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/nested/parts"
)

type Alias = kv.Store

type Composite struct{ parts.Base }

// Reported: a variadic list of stores, and a Descriptor method promoted from
// a field declared in another package.
func Compose(stores ...kv.Store) *Composite { return nil }

// Reported: a slice of managed stores, and a result by value.
func Shard(stores []kv.ManagedStore) Composite { return Composite{} }

// Reported: the store interface itself.
func Erase(inner kv.Store) kv.Store { return inner }

// Reported: a type parameter constrained to be a store.
func Generic[S kv.Store](inner S) *Composite { return nil }

// Reported: a store reached through an alias.
func ViaAlias(inner Alias) *Composite { return nil }

// Not reported: the result's type has no Descriptor method.
func Borrow(inner kv.Store) *parts.Plain { return nil }

// Not reported: the store is not the first parameter.
func Later(name string, inner kv.Store) *Composite { return nil }

// Reported: an interface that embeds the store, which is what a wrapper
// needing something narrower than any store asks for.
func Watching(inner parts.Watching) *Composite { return nil }

// Reported: a list of those.
func ShardWatching(stores []parts.Watching) *Composite { return nil }

// Reported: an interface written in place.
func Inline(inner interface {
	kv.Store
	Close() error
}) *Composite {
	return nil
}

// Reported: a type parameter whose constraint is written in place.
func GenericInline[S interface {
	kv.Store
	Close() error
}](inner S) *Composite {
	return nil
}

// Reported: a type defined from the store rather than aliased to it.
func ViaDefined(inner parts.Backend) *Composite { return nil }

// Reported: the members keyed by name, which a sharded store takes.
func Keyed(stores map[string]kv.Store) *Composite { return nil }

// Reported: a fixed number of members, which a two-tier cache takes.
func Tiered(stores [2]kv.Store) *Composite { return nil }
`,
		"nested/parts/parts.go": `package parts

import "github.com/iqhive/iqkvs"

type Base struct{}

func (Base) Descriptor() iqkvs.Descriptor { return iqkvs.Descriptor{} }

type Plain struct{}

// Watching is the narrower interface a wrapper asks for when it needs to be
// told about changes as well as to read and write.
type Watching interface {
	iqkvs.Store
	Watch()
}

// Backend is the store under another name, which a package gives it when the
// name says what it is for.
type Backend iqkvs.Store
`,
	})
}

// The rule has to report every shape of wrapper constructor and nothing else,
// because the gate built on it fails on a constructor with no row: a shape it
// misses is a wrapper that escapes the gate, and a function it reports that is
// not a wrapper is a row somebody has to invent to make the gate pass.
func TestWrapperConstructorsFindsEveryShapeAndNothingElse(t *testing.T) {
	root := wrapperTree(t)

	// Asked from a directory deep inside the tree, as a test in one module of
	// the repository asks about all of them.
	found, err := WrapperConstructors(filepath.Join(root, "nested", "parts"))
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(found))
	for _, c := range found {
		names = append(names, c.Name)
	}

	want := []string{
		"github.com/iqhive/iqkvs.Describe",
		"github.com/iqhive/iqkvs.MakeTyped",
		"github.com/iqhive/iqkvs.Wrap",
		"github.com/iqhive/iqkvs.WrapOrFail",
		"github.com/iqhive/iqkvs/gen.Rewrap",
		"github.com/iqhive/iqkvs/gen.WrapOnLinux",
		"github.com/iqhive/iqkvs/nested.Compose",
		"github.com/iqhive/iqkvs/nested.Erase",
		"github.com/iqhive/iqkvs/nested.Generic",
		"github.com/iqhive/iqkvs/nested.GenericInline",
		"github.com/iqhive/iqkvs/nested.Inline",
		"github.com/iqhive/iqkvs/nested.Keyed",
		"github.com/iqhive/iqkvs/nested.Shard",
		"github.com/iqhive/iqkvs/nested.ShardWatching",
		"github.com/iqhive/iqkvs/nested.Tiered",
		"github.com/iqhive/iqkvs/nested.ViaAlias",
		"github.com/iqhive/iqkvs/nested.ViaDefined",
		"github.com/iqhive/iqkvs/nested.Watching",
	}
	if !slices.Equal(names, want) {
		t.Errorf("the scan reported\n  %s\nand the tree declares\n  %s", strings.Join(names, "\n  "), strings.Join(want, "\n  "))
	}

	for _, c := range found {
		if c.Name == "github.com/iqhive/iqkvs/nested.Erase" && !strings.Contains(c.Why, "store interface") {
			t.Errorf("a function returning the store interface was reported for %q", c.Why)
		}
		if c.Name == "github.com/iqhive/iqkvs.WrapOrFail" && c.Position != "store.go:33" {
			t.Errorf("WrapOrFail was placed at %s", c.Position)
		}
	}
}

// The scan over this repository has to see the wrappers every layer of it
// declares, including one in a module the root module does not require, which
// is the case reading files rather than importing packages exists for; and it
// must not see a driver, whose constructor takes a context and not a store.
func TestWrapperConstructorsReadsThisRepository(t *testing.T) {
	found, err := WrapperConstructors(".")
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, c := range found {
		names[c.Name] = true
		if strings.HasPrefix(c.Name, "github.com/iqhive/iqkvs/driver/") {
			t.Errorf("a driver was reported as a wrapper: %s", c)
		}
	}
	for _, want := range []string{
		"github.com/iqhive/iqkvs.DefaultTTL",
		"github.com/iqhive/iqkvs.MapKeys",
		"github.com/iqhive/iqkvs.Typed",
		"github.com/iqhive/iqkvs.WithTimeout",
		"github.com/iqhive/iqkvs/emulate.Wrap",
		"github.com/iqhive/iqkvs/kvtest.NewFaulty",
		"github.com/iqhive/iqkvs/middleware/validate.Wrap",
		"github.com/iqhive/iqkvs/namespace.Prefix",
	} {
		if !names[want] {
			t.Errorf("the scan did not report %s", want)
		}
	}
}
