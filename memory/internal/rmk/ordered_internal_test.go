package rmk

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// The claim that switching the option off leaves the table as it was, stated
// where it can be checked rather than inferred from counters that happen to
// agree. A table built unordered must allocate no ordered identifiers at all,
// through every path that publishes a generation: the three write classes, a
// deletion, a sweep and a rebuild.
//
// Counters alone would not catch a table that maintained the order anyway and
// merely refused to walk it, because maintaining it changes no counter. What
// it changes is a copy the size of the shard on every structural write, which
// is the cost this test exists to keep at zero.
func TestAnUnorderedTableBuildsNoOrderedIdentifiers(t *testing.T) {
	tbl := New(Config{Shards: 2})
	churn(t, tbl)

	for i := range tbl.shards {
		if ord := tbl.shards[i].gen.Load().ord; ord != nil {
			t.Errorf("shard %d holds %d ordered identifiers; an unordered table pays for none", i, len(ord))
		}
	}
}

// The ordered identifiers are a second structure beside the index, and a
// second structure is only worth having while it names exactly what the first
// one does. Every write path maintains it separately, so this checks the
// invariant after all of them at once: the same identifiers as the occupied
// index slots, no more and no fewer, and sorted by the key each one resolves to.
//
// Occupied and not unexpired, which is the whole of the view this run takes and
// the reason the test below this one exists. An entry that has expired and has
// not been swept occupies a slot, so it is in here, and the assertion against
// [generation.entries] would fail if it were not.
//
// The failure this protects against is not a walk in the wrong order, which
// the sortedness tests catch, but a walk that quietly omits a key or offers
// one that has been deleted. Both look like a correct ordered scan of the
// wrong data.
func TestTheOrderedIdentifiersNameExactlyWhatTheIndexNames(t *testing.T) {
	tbl := New(Config{Shards: 4, Ordered: true})
	churn(t, tbl)

	for i := range tbl.shards {
		g := tbl.shards[i].gen.Load()

		live := map[uint32]struct{}{}
		for _, sl := range g.idx.slots {
			if sl.id != idEmpty && sl.id != idDead {
				live[sl.id] = struct{}{}
			}
		}
		if len(g.ord) != len(live) {
			t.Errorf("shard %d: %d ordered identifiers against %d live index slots",
				i, len(g.ord), len(live))
		}
		if int64(len(g.ord)) != g.entries {
			t.Errorf("shard %d: %d ordered identifiers against %d entries", i, len(g.ord), g.entries)
		}

		var previous []byte
		seen := map[uint32]struct{}{}
		for pos, id := range g.ord {
			if _, ok := live[id]; !ok {
				t.Fatalf("shard %d position %d names payload %d, which no live index slot names", i, pos, id)
			}
			if _, twice := seen[id]; twice {
				t.Fatalf("shard %d names payload %d twice", i, id)
			}
			seen[id] = struct{}{}

			key, ok := g.keyOf(id)
			if !ok {
				t.Fatalf("shard %d position %d names payload %d, whose key is not in the arena", i, pos, id)
			}
			if previous != nil && compareKeys(previous, string(key)) >= 0 {
				t.Fatalf("shard %d holds %q after %q", i, key, previous)
			}
			previous = slices.Clone(key)
		}
	}
}

// Which of the two views the ordered identifiers are counted in, stated where a
// caller can check it rather than left to be inferred from a length. The run
// counts what the shard holds. A walk counts what an operation can see. On a
// table that expires anything those are different numbers, and the package
// documentation quotes the first as what a structural write copies and what an
// ordered shard costs in memory, so the first is the one that has to be true.
//
// Both sides are asserted because either alone is satisfied by the wrong
// answer: a run that had dropped the expired entries would still make an
// ordered walk offer nothing, and a walk that ignored expiry would still leave
// the run the right length. The delete afterwards is the reason the run may not
// take the walk's view at all. It addresses the run by the identifier the index
// gave the entry, so a run that had dropped an entry the index still names
// answers a delete of that key with a corruption error, and the key is one an
// ordinary caller may well delete precisely because it has expired.
//
// The clock is a parameter here rather than a wall clock, so nothing waits and
// nothing is timing-dependent. The table is built ordered because the run does
// not exist otherwise; everything else is the default.
func TestTheOrderedRunHoldsWhatTheIndexNamesAndNotWhatAWalkSees(t *testing.T) {
	const (
		deadline = 100
		after    = deadline + 1
		n        = 64
	)

	tbl := New(Config{Shards: 1, Ordered: true})
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(i)
		setOrdered(t, tbl, keys[i], "v", deadline, 0)
	}

	g := tbl.shards[0].gen.Load()
	if len(g.ord) != n {
		t.Fatalf("the run holds %d identifiers after %d keys were written", len(g.ord), n)
	}

	var seen int
	tbl.Range(after, func(string, engine.Record) bool { seen++; return true })
	if seen != 0 {
		t.Errorf("an ordered walk offered %d of the %d entries whose expiry has passed; "+
			"a walk takes the operation's view", seen, n)
	}

	g = tbl.shards[0].gen.Load()
	if len(g.ord) != n {
		t.Errorf("the run holds %d identifiers while the shard holds %d entries no sweep has "+
			"reached; the run takes the index's view and a structural write copies all of it",
			len(g.ord), n)
	}
	if int64(len(g.ord)) != g.entries {
		t.Errorf("the run holds %d identifiers against %d entries", len(g.ord), g.entries)
	}

	// The copy the documentation quotes, made after the clock has passed. A
	// structural write splices the new key into the run it found, and the run
	// it found is the whole shard, so this is the assertion that says the four
	// bytes are per entry the index names. A table that had pruned the run to
	// what a walk offers would leave one identifier here.
	setOrdered(t, tbl, "zzz", "v", 0, after)
	g = tbl.shards[0].gen.Load()
	if len(g.ord) != n+1 {
		t.Errorf("the run holds %d identifiers after a structural write past the expiry of the "+
			"%d entries before it; that write copied the shard's entries and not the entries a "+
			"walk offers, so all of them are still here", len(g.ord), n)
	}

	// The delete a run taking the walk's view could not answer.
	res, err := tbl.Update(tbl.Hash(keys[0]), keys[0], after, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q, whose expiry has passed and which no sweep has reached: %v", keys[0], err)
	}
	if res.Action != engine.ActionDelete {
		t.Errorf("deleting %q reported %v", keys[0], res.Action)
	}
	if g = tbl.shards[0].gen.Load(); len(g.ord) != n {
		t.Errorf("the run holds %d identifiers after one of the %d it held was deleted",
			len(g.ord), n+1)
	}
}

// setOrdered writes one key, so that the test above says what it is doing
// rather than what an [engine.UpdateFunc] looks like.
func setOrdered(t *testing.T, tbl *Table, key, val string, exp, now int64) {
	t.Helper()
	if _, err := tbl.Update(tbl.Hash(key), key, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: val, Exp: exp}, engine.ActionSet, nil
	}); err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// An ordered entry costs four bytes and no pointer, which is the number the
// package documentation and [Config.Ordered] both quote as what the option
// costs in memory and what it costs the collector. It is a property of the
// element type, so it is pinned here rather than asserted in prose: widening
// it to an int would double the copy every structural write makes, and
// changing it to anything the collector traces would put a pointer back on the
// per-entry budget this design exists to keep empty.
func TestAnOrderedIdentifierIsFourBytesAndNoPointer(t *testing.T) {
	typ := reflect.TypeFor[generation]().Field(orderedFieldIndex(t)).Type
	if got := typ.Elem().Size(); got != 4 {
		t.Errorf("an ordered identifier is %d bytes, want 4", got)
	}
	if path, found := pointerField(typ.Elem(), "ordered identifier"); found {
		t.Errorf("%s: the collector would trace it once per entry of an ordered table", path)
	}
}

// orderedFieldIndex finds the ordered identifiers in the generation, so that
// the test above names the field rather than a position that moves.
func orderedFieldIndex(t *testing.T) int {
	t.Helper()
	typ := reflect.TypeFor[generation]()
	field, ok := typ.FieldByName("ord")
	if !ok {
		t.Fatal("the generation has no field named ord; update this test with the layout")
	}
	return field.Index[0]
}

// A compaction renumbers the identifiers, and an ordered table renumbers them
// in key order, so the shard it publishes holds the keys in the arena in the
// order a walk reads them. That is the locality the option was placed in this
// table to get: an ordered walk of a freshly compacted shard runs forwards
// through the arena rather than jumping about it.
//
// The generation checked is the one the compaction itself published, because
// this is a property of a rebuild and not an invariant: the writes that follow
// append at the end of the arena, so the very next insert of a small key puts
// it after every key it sorts before.
func TestCompactionLaysAnOrderedShardOutInKeyOrder(t *testing.T) {
	tbl := New(Config{Shards: 1, Ordered: true})
	s := &tbl.shards[0]

	for i := range 400 {
		put(t, tbl, "key-"+strconv.Itoa((i*7919)%400), strings.Repeat("v", 200), 0)
	}

	var compacted *generation
	for round := range 40 {
		for i := range 400 {
			before := s.compactions.Load()
			put(t, tbl, "key-"+strconv.Itoa((i*7919)%400), strconv.Itoa(round)+strings.Repeat("w", 200), 0)
			if s.compactions.Load() != before {
				compacted = s.gen.Load()
				break
			}
		}
		if compacted != nil {
			break
		}
	}
	if compacted == nil {
		t.Fatal("the shard never compacted, so this test says nothing about a rebuild")
	}

	// The claim is about the keys and the bytes, so it is checked against the
	// keys and the bytes. Checking that the identifiers ascend proves nothing:
	// a rebuild numbers them as it appends, so they ascend whatever order it
	// copies in, and this test passed unchanged on a rebuild that copied in
	// slot order until it was written this way.
	type placed struct {
		key []byte
		off uint64
	}
	entries := make([]placed, 0, len(compacted.ord))
	for pos, id := range compacted.ord {
		e, ok := compacted.vec.Get(pages.ID(id))
		if !ok {
			t.Fatalf("position %d names payload %d, which the vector does not hold", pos, id)
		}
		key, ok := compacted.keyOf(id)
		if !ok {
			t.Fatalf("position %d names payload %d, whose key is not in the arena", pos, id)
		}
		entries = append(entries, placed{key: slices.Clone(key), off: e.Off})
	}
	if len(entries) == 0 {
		t.Fatal("the compacted shard is empty, so its layout says nothing")
	}
	slices.SortFunc(entries, func(a, b placed) int { return bytes.Compare(a.key, b.key) })

	previous := entries[0].off
	for _, e := range entries[1:] {
		if e.off <= previous {
			t.Fatalf("%q sits at arena offset %d, which is not past the offset %d of the key before it; "+
				"a compacted ordered shard does not lay its arena out in key order",
				e.key, e.off, previous)
		}
		previous = e.off
	}
}

// The package documentation counts what a table built without the option still
// pays for, and a count written in prose is a count nothing checks. This one has
// been wrong twice: once in both directions, and once by a whole method, because
// [Table.ExpireKeys] maintains the ordered identifiers exactly as the sweep does
// and was left out of the enumeration. So the count is taken from the source
// here, and the sentence is held to it.
//
// The source is the package and not one file of it. The sentence is about what a
// table built without the option pays, and a table is the package, so a site
// added to any file of it is a site the sentence has to have counted. Parsing
// rmk.go alone was how a site in ordered.go would have gone uncounted, which is
// the way this count went wrong the first two times, only quieter.
//
// A site is an if or switch whose condition is the ordered flag or a local that flag
// decided, which is what the documentation means by the predicate. A site
// reached per entry is one inside a loop, or inside a function literal, since
// the only function literal holding one is the per-entry copy a rebuild's loop
// calls, which is the same loop one frame further in.
//
// A reworded sentence fails this as surely as a miscounted one. That is
// deliberate: the sentence and the source are one claim, and the way to keep
// them together is to make moving one of them move the other.
func TestTheDocumentedPredicateSitesAreTheOnesInTheSource(t *testing.T) {
	files, doc := parsePackage(t)

	var total, perEntry, onTheFlag int
	var walk func(n ast.Node, inLoop bool)
	walk = func(n ast.Node, inLoop bool) {
		if n == nil {
			return
		}

		var conditions []ast.Expr
		switch stmt := n.(type) {
		case *ast.IfStmt:
			conditions = append(conditions, stmt.Cond)
		case *ast.SwitchStmt:
			conditions = append(conditions, stmt.Tag)
			if stmt.Tag == nil {
				for _, clause := range stmt.Body.List {
					conditions = append(conditions, clause.(*ast.CaseClause).List...)
				}
			}
		}
		for _, condition := range conditions {
			kind := predicateKind(condition)
			switch kind {
			case predicateFlag:
				total++
				onTheFlag++
			case predicateLocal:
				total++
			case predicateOther:
			}
			if kind != predicateOther && inLoop {
				perEntry++
			}
		}
		inner := inLoop
		switch n.(type) {
		case *ast.RangeStmt, *ast.ForStmt, *ast.FuncLit:
			inner = true
		case *ast.FuncDecl:
			inner = false
		}
		for _, child := range children(n) {
			walk(child, inner)
		}
	}
	for _, file := range files {
		for _, decl := range file.Decls {
			walk(decl, false)
		}
	}

	// Folded and unwrapped, because the sentences below start sentences in the
	// documentation and are wrapped across its lines, and a count changes with
	// neither.
	doc = strings.ToLower(strings.Join(strings.Fields(doc), " "))
	for _, want := range []string{
		"there are " + numberWord(t, total) + ".",
		numberWord(t, perEntry) + " of the " + numberWord(t, total) + " are reached per entry",
		numberWord(t, onTheFlag) + " of them test the flag itself",
		"the other " + numberWord(t, total-onTheFlag) + " test a local",
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("the source has %d predicate sites, %d of them reached per entry and %d "+
				"testing the flag itself, so the package documentation should say %q and does "+
				"not; count the sites and say the number, or say the shape without one",
				total, perEntry, onTheFlag, want)
		}
	}
}

// parsePackage parses every file of this package that ships, and returns them
// with the package documentation.
//
// The test files are left out because the count is of what a built table pays,
// and a predicate in a test is paid by the test. The directory is read rather
// than listed, so a new file joins the count by existing rather than by
// somebody remembering to add it here, which is the whole point of parsing the
// package.
func parsePackage(t *testing.T) ([]*ast.File, string) {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("reading the package directory: %v", err)
	}

	fset := token.NewFileSet()
	var (
		files []*ast.File
		names []string
		doc   string
	)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.ParseComments)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		if file.Doc != nil {
			doc = file.Doc.Text()
		}
		files = append(files, file)
		names = append(names, name)
	}

	if len(files) == 0 {
		t.Fatal("the package directory holds no source, so there is nothing to count")
	}
	if doc == "" {
		t.Fatalf("none of %v carries the package documentation, so there is nothing "+
			"holding this count", names)
	}
	t.Logf("counted the predicate sites in %v", names)
	return files, doc
}

// predicate names what a conditional in this package is testing.
type predicate int

const (
	// predicateOther is every condition that is not the ordered predicate.
	predicateOther predicate = iota
	// predicateFlag is the ordered flag itself, on the table or on a
	// snapshot's copy of it.
	predicateFlag
	// predicateLocal is a local the flag decided, which is nil in a table
	// built without the option and non-nil in one built with it.
	predicateLocal
)

// predicateKind classifies one condition.
//
// It matches the shapes rather than the identifiers alone, so that an unrelated
// field called ordered or an unrelated nil check is not counted as a site the
// option costs. It is applied to every file of the package, so the shapes are
// the ones any of them may hold and not the ones rmk.go happens to.
func predicateKind(cond ast.Expr) predicate {
	if sel, ok := cond.(*ast.SelectorExpr); ok && sel.Sel.Name == "ordered" {
		return predicateFlag
	}
	bin, ok := cond.(*ast.BinaryExpr)
	if !ok || bin.Op != token.NEQ {
		return predicateOther
	}
	name, ok := bin.X.(*ast.Ident)
	if !ok || (name.Name != "ord" && name.Name != "dropped") {
		return predicateOther
	}
	if nil_, ok := bin.Y.(*ast.Ident); !ok || nil_.Name != "nil" {
		return predicateOther
	}
	return predicateLocal
}

// children returns the nodes below n, so that the walk above can carry whether
// it is inside a loop rather than losing it to [ast.Inspect].
func children(n ast.Node) []ast.Node {
	var out []ast.Node
	ast.Inspect(n, func(c ast.Node) bool {
		if c == nil || c == n {
			return c == n
		}
		out = append(out, c)
		return false
	})
	return out
}

// numberWord spells a small number the way the documentation spells it.
func numberWord(t *testing.T, n int) string {
	t.Helper()
	words := []string{
		"zero", "one", "two", "three", "four", "five", "six", "seven", "eight",
		"nine", "ten", "eleven", "twelve", "thirteen", "fourteen", "fifteen",
		"sixteen", "seventeen", "eighteen", "nineteen", "twenty",
	}
	if n < 0 || n >= len(words) {
		t.Fatalf("there are %d predicate sites, which is past what this test can spell", n)
	}
	return words[n]
}

// churn drives a table through every path that publishes a generation:
// insertions, overwrites with new bytes and with the stored bytes, deletions,
// expiry by name and expiry by sweep, and enough waste to force a rebuild.
//
// Both halves of reclamation, because they are two paths through the ordered
// identifiers rather than one: a sweep decides what to drop by walking the
// shard, and [Table.ExpireKeys] is handed the names. The second was maintained
// here and exercised nowhere, so an expiry that left the order naming a payload
// it had just removed was invisible to the assertions this drives.
//
// It is deterministic, so a failure is reproducible, and it is shared by the
// tests above so that they all cover the same paths.
func churn(t *testing.T, tbl *Table) {
	t.Helper()
	const now = 1 << 40

	r := rand.New(rand.NewPCG(1, 2))
	keys := make([]string, 0, 800)
	for i := range 800 {
		keys = append(keys, "key-"+strconv.Itoa((i*7919)%800))
	}

	for _, k := range keys {
		put(t, tbl, k, strings.Repeat("v", 64), 0)
	}
	// A separate family that expires, written once and never overwritten, so
	// that the sweep at the end has something to reclaim. Giving an expiry to
	// a key the churn below rewrites clears it again, which left the sweep
	// with nothing to do and this workload silently not covering it.
	expiring := make([]string, 0, 200)
	for i := range 200 {
		expiring = append(expiring, "exp-"+strconv.Itoa((i*397)%200))
	}
	for round := range 24 {
		for i, k := range keys {
			switch i % 4 {
			case 0:
				put(t, tbl, k, strconv.Itoa(round)+strings.Repeat("w", 64), 0)
			case 1:
				put(t, tbl, k, strings.Repeat("v", 64), 0)
			case 2:
				drop(t, tbl, k)
			default:
				if r.IntN(2) == 0 {
					drop(t, tbl, k)
					put(t, tbl, k, "back", 0)
				}
			}
		}
		for i, k := range keys {
			if i%4 == 2 {
				put(t, tbl, k, "again", 0)
			}
		}
	}

	batch := keys[:64]
	hs := make([]uint64, len(batch))
	for i, k := range batch {
		hs[i] = tbl.Hash(k)
	}
	for _, atomicBatch := range []bool{false, true} {
		if _, err := tbl.UpdateMany(hs, batch, 0,
			func(_ int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: "batched"}, engine.ActionSet, nil
			}, atomicBatch); err != nil {
			t.Fatalf("batch (atomic=%v): %v", atomicBatch, err)
		}
	}

	// Named for removal rather than found by a walk, and filed by shard the
	// way the front end files them; see [engine.Engine.ExpireKeys].
	named := make([]string, 0, 200)
	for i := range 200 {
		named = append(named, "due-"+strconv.Itoa((i*397)%200))
	}
	byShard := make([][]string, tbl.Shards())
	for _, k := range named {
		put(t, tbl, k, "due", now)
		shard := ihash.Shard(tbl.Hash(k), len(tbl.shards))
		byShard[shard] = append(byShard[shard], k)
	}
	reclaimed := 0
	for shard, keys := range byShard {
		reclaimed += tbl.ExpireKeys(shard, now, keys, nil)
	}
	if reclaimed != len(named) {
		t.Fatalf("expiring by name reclaimed %d entries of %d, so this workload did not cover "+
			"the targeted half of reclamation", reclaimed, len(named))
	}

	for _, k := range expiring {
		put(t, tbl, k, "expiring", now)
	}
	swept := 0
	for shard := range tbl.Shards() {
		n, _ := tbl.SweepShard(shard, now, 1<<20, nil)
		swept += n
	}
	if swept != len(expiring) {
		t.Fatalf("the sweep reclaimed %d entries of %d, so this workload did not cover the sweep",
			swept, len(expiring))
	}
}
