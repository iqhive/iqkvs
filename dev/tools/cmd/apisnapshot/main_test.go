package main

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func snapshotOf(t *testing.T, src string) []string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := snapshot(dir)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func contains(lines []string, substr string) bool {
	for _, line := range lines {
		if strings.Contains(line, substr) {
			return true
		}
	}
	return false
}

func TestUnexportedDeclarationsAreExcluded(t *testing.T) {
	got := snapshotOf(t, `package p

type Exported struct{ Field int; hidden int }
type hidden struct{ Field int }

func Public() {}
func private() {}
`)
	for _, want := range []string{"type Exported", "field Exported.Field"} {
		if !contains(got, want) {
			t.Errorf("snapshot omits %q: %v", want, got)
		}
	}
	for _, unwanted := range []string{"hidden", "private"} {
		if contains(got, unwanted) {
			t.Errorf("snapshot includes unexported %q: %v", unwanted, got)
		}
	}
}

// An exported method on an unexported type is not API, however public its name
// looks. Including such methods fills the snapshot with detail nobody can
// depend on, which buries the changes that matter.
func TestMethodsOnUnexportedTypesAreExcluded(t *testing.T) {
	got := snapshotOf(t, `package p

type Exported struct{}
func (e *Exported) Visible() {}

type internal struct{}
func (i *internal) Error() string { return "" }
func (i internal) Also() {}
`)
	if !contains(got, "Visible") {
		t.Errorf("a method on an exported type was dropped: %v", got)
	}
	if contains(got, "internal") {
		t.Errorf("a method on an unexported type was included: %v", got)
	}
}

// The point of the whole tool: a signature change must show up.
func TestSignatureChangesAreVisible(t *testing.T) {
	before := snapshotOf(t, `package p

type Counter interface{ Increment(key string, delta int64, ttl int) (int64, error) }
`)
	after := snapshotOf(t, `package p

type Counter interface{ Increment(key string, delta int64) (int64, error) }
`)
	if reflect.DeepEqual(before, after) {
		t.Fatal("removing an interface method parameter produced an identical snapshot")
	}
}

func TestFieldTypeChangesAreVisible(t *testing.T) {
	before := snapshotOf(t, "package p\n\ntype Options struct{ Limit int }\n")
	after := snapshotOf(t, "package p\n\ntype Options struct{ Limit int64 }\n")
	if reflect.DeepEqual(before, after) {
		t.Fatal("changing a field's type produced an identical snapshot")
	}
}

func TestDocumentationChangesAreInvisible(t *testing.T) {
	// A comment change is not an API change, and treating it as one would make
	// the gate noisy enough to be ignored.
	before := snapshotOf(t, "package p\n\n// Old words.\nfunc F(a int) {}\n")
	after := snapshotOf(t, "package p\n\n// Completely different words, at length.\nfunc F(a int) {}\n")
	if !reflect.DeepEqual(before, after) {
		t.Errorf("a comment change altered the snapshot:\n%v\nversus\n%v", before, after)
	}
}

func TestGenericsAreRecorded(t *testing.T) {
	got := snapshotOf(t, "package p\n\nfunc Map[K comparable, V any](m map[K]V) []K { return nil }\n")
	if !contains(got, "[K comparable, V any]") {
		t.Errorf("type parameters were dropped: %v", got)
	}
}

func TestOutputIsSortedAndDeduplicated(t *testing.T) {
	got := snapshotOf(t, `package p

type B struct{}
type A struct{}
const X = 1
`)
	if !sort.StringsAreSorted(got) {
		t.Errorf("the snapshot is not sorted: %v", got)
	}
	for i := 1; i < len(got); i++ {
		if got[i] == got[i-1] {
			t.Errorf("duplicate entry %q", got[i])
		}
	}
}

func TestEmbeddedMembersAreRecorded(t *testing.T) {
	got := snapshotOf(t, `package p

type Reader interface{ Read() }
type Store interface{ Reader; Write() }
type Wrapper struct{ Reader }
`)
	if !contains(got, "(embedded)") {
		t.Errorf("embedded members were dropped: %v", got)
	}
}

// Dropping the equals sign from an alias declaration makes the snapshot
// report a distinct type. GetResult is an alias of TypedResult[[]byte].
func TestAliasesAreDistinguishedFromDefinedTypes(t *testing.T) {
	defined := snapshotOf(t, "package p\n\ntype Pair[T any] struct{ A, B T }\ntype Bytes Pair[[]byte]\n")
	alias := snapshotOf(t, "package p\n\ntype Pair[T any] struct{ A, B T }\ntype Bytes = Pair[[]byte]\n")
	if reflect.DeepEqual(defined, alias) {
		t.Fatal("turning a defined type into an alias produced an identical snapshot")
	}
	if !contains(alias, "type Bytes = Pair[[]byte]") {
		t.Errorf("the alias is not recorded as one: %v", alias)
	}
}
