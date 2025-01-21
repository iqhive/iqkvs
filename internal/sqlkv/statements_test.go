package sqlkv

import (
	"regexp"
	"testing"
)

// TestTheCatalogueIsConsistent holds every group's share of the catalogue to
// the rules that let seven groups add statements in parallel: identifiers in
// the group's own range, no identifier or name twice, names a golden file and
// a fake driver can carry.
func TestTheCatalogueIsConsistent(t *testing.T) {
	name := regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	ids := map[StmtID]string{}
	names := map[string]StmtID{}
	for _, g := range catalogGroups() {
		if g.lo > g.hi || g.hi > maxStmtID {
			t.Errorf("%s: the range %d to %d is not inside 1 to %d", g.name, g.lo, g.hi, maxStmtID)
		}
		for _, e := range g.entries() {
			if e.ID < g.lo || e.ID > g.hi {
				t.Errorf("%s: %q has identifier %d, outside %d to %d", g.name, e.Name, e.ID, g.lo, g.hi)
			}
			if prior, dup := ids[e.ID]; dup {
				t.Errorf("identifier %d is both %q and %q", e.ID, prior, e.Name)
			}
			ids[e.ID] = e.Name
			if prior, dup := names[e.Name]; dup {
				t.Errorf("the name %q is both %d and %d", e.Name, prior, e.ID)
			}
			names[e.Name] = e.ID
			if !name.MatchString(e.Name) {
				t.Errorf("%d: the name %q is not snake_case", e.ID, e.Name)
			}
		}
	}
	all := Catalog()
	if len(all) != len(ids) {
		t.Errorf("Catalog has %d entries and the groups %d", len(all), len(ids))
	}
	for i := 1; i < len(all); i++ {
		if all[i-1].ID >= all[i].ID {
			t.Errorf("Catalog is not in identifier order at %d", i)
		}
	}
	for _, id := range []StmtID{StmtPing, StmtMeta, StmtGet, StmtSet, StmtDelete} {
		if _, ok := ids[id]; !ok {
			t.Errorf("the foundation's statement %d is missing", id)
		}
	}
}

func TestParamNamesAreClosedAndDistinct(t *testing.T) {
	seen := map[string]Param{}
	for _, p := range Params() {
		name := p.String()
		if name == "" {
			t.Errorf("parameter %d has no name", p)
			continue
		}
		if prior, dup := seen[name]; dup {
			t.Errorf("%q names both %d and %d", name, prior, p)
		}
		seen[name] = p
		if back, ok := paramByName(name); !ok || back != p {
			t.Errorf("%q does not find parameter %d", name, p)
		}
	}
	if len(seen) != int(paramCount)-1 {
		t.Errorf("%d parameters named of %d", len(seen), int(paramCount)-1)
	}
	if Param(0).String() != "" || paramCount.String() != "" {
		t.Error("a value outside the closed set has a name")
	}
	if _, ok := paramByName("key"); ok {
		t.Error("a name outside the closed set was found")
	}
}
