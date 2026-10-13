package suites

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs/dev/integration"
)

// What holds the two etcd registrations of the etcd lease strategy to the sweep their cells
// actually perform.
//
// Every other suite's cell count is held true by a test that enumerates the
// cells and counts the ones the match admits. These two cannot be: their cells
// are in a test package of driver/etcd, which is another module, and a test
// package of another module is not importable from here at all. So the counts
// were written out in the registration with a sentence asking whoever changed
// one to change the other, and that is the whole of what stood between the
// projection and the sweep.
//
// It failed. A fourth batch size was added to the driver's sweep, the count in
// the registration stayed at three, and the campaign admitted twelve cells to a
// suite that runs sixteen. Nothing in the tree could have said so before the
// run: the runner compares the cells a registration declares with the cells that
// produced rows, which is a check that needs a container, a stack and several
// minutes, and this is a check that needs a file.
//
// It reads the driver's benchmark file rather than running it, which is weaker
// than enumerating cells and is what the cells being in another module leaves
// available. The weakness is bounded in the direction that matters: every list
// this reads is a list the sweep ranges over, so a list that grows or shrinks is
// seen, and a driver that restructures its sweep so that these lists are no
// longer there fails this test rather than passing it quietly.

// driverEtcdBenchFile is the driver's own benchmark file, from this package.
//
// A path rather than an import, because that is the only way this module can
// reach it. The file is in the repository whether or not the workspace is on,
// so the test does not depend on a build that resolves another module.
const driverEtcdBenchFile = "../../../driver/etcd/bench_test.go"

// The functions in that file whose sweeps these registrations count.
const (
	etcdLeaseBenchmark = "BenchmarkEtcdLeases"
	etcdBatchBenchmark = "BenchmarkEtcdBatchReads"
	etcdBatchSizeList  = "benchBatchSizes"
)

// TestTheEtcdSweepsAreTheOnesTheDriverRuns holds each count in the etcd
// registrations to the list in the driver that decides it.
func TestTheEtcdSweepsAreTheOnesTheDriverRuns(t *testing.T) {
	file := parseDriverEtcdBench(t)

	t.Run("the lease strategies", func(t *testing.T) {
		got := rangedListLength(t, file, etcdLeaseBenchmark, "LeaseStrategy")
		if got != etcdLeaseStrategies {
			t.Errorf("%s sweeps %d lease strategies and the registration counts %d; "+
				"the suite would be projected from the wrong number and the runner would refuse the run that found it",
				etcdLeaseBenchmark, got, etcdLeaseStrategies)
		}
	})

	t.Run("the batched-read sweep", func(t *testing.T) {
		forms := rangedListLength(t, file, etcdBatchBenchmark, "BatchReadMode")
		if forms != etcdBatchForms {
			t.Errorf("%s sweeps %d batched-read forms and the registration counts %d", etcdBatchBenchmark, forms, etcdBatchForms)
		}
		outcomes := rangedListLength(t, file, etcdBatchBenchmark, "string")
		if outcomes != etcdBatchOutcomes {
			t.Errorf("%s sweeps %d outcomes and the registration counts %d", etcdBatchBenchmark, outcomes, etcdBatchOutcomes)
		}
		sizes := returnedListLength(t, file, etcdBatchSizeList)
		if sizes != etcdBatchSizes {
			t.Errorf("%s returns %d batch sizes and the registration counts %d; this is the drift that admitted twelve cells "+
				"to a suite that ran sixteen", etcdBatchSizeList, sizes, etcdBatchSizes)
		}
	})

	t.Run("the registrations state the product", func(t *testing.T) {
		if got := registeredCells(t, "etcdleases"); got != etcdLeaseStrategies {
			t.Errorf("the etcdleases suite states %d cells and its sweep is %d strategies at the one key count its match selects",
				got, etcdLeaseStrategies)
		}
		want := etcdBatchForms * etcdBatchSizes * etcdBatchOutcomes
		if got := registeredCells(t, "etcdbatch"); got != want {
			t.Errorf("the etcdbatch suite states %d cells and its sweep is %d", got, want)
		}
	})
}

// parseDriverEtcdBench reads the driver's benchmark file into a syntax tree.
//
// It fails rather than skips when the file is not there. A check that quietly
// passes on a tree it could not read is the check this test exists to replace.
func parseDriverEtcdBench(t *testing.T) *ast.File {
	t.Helper()
	src, err := os.ReadFile(driverEtcdBenchFile)
	if err != nil {
		t.Fatalf("reading the driver's benchmark file, which is what these registrations count: %v", err)
	}
	file, err := parser.ParseFile(token.NewFileSet(), driverEtcdBenchFile, src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parsing %s: %v", driverEtcdBenchFile, err)
	}
	return file
}

// rangedListLength is how many elements are in the slice literal of the named
// element type that the named function ranges over.
//
// One literal per element type, because a sweep that ranged over two lists of
// one type would be two axes this could not tell apart, and a count taken from
// whichever came first would be a number nobody could check.
func rangedListLength(t *testing.T, file *ast.File, function, element string) int {
	t.Helper()
	found, count := 0, 0
	ast.Inspect(functionNamed(t, file, function), func(n ast.Node) bool {
		rng, ok := n.(*ast.RangeStmt)
		if !ok {
			return true
		}
		if n, ok := literalLength(rng.X, element); ok {
			found++
			count = n
		}
		return true
	})
	switch found {
	case 1:
		return count
	case 0:
		t.Fatalf("%s ranges over no []%s, so the sweep this registration counts is not where this test looks for it; "+
			"whoever restructured it owes this test the new shape", function, element)
	default:
		t.Fatalf("%s ranges over %d separate []%s, and this test cannot say which of them the registration counts", function, found, element)
	}
	return 0
}

// returnedListLength is how many elements are in the slice literal the named
// function returns, which is how the driver states a sweep it uses twice.
func returnedListLength(t *testing.T, file *ast.File, function string) int {
	t.Helper()
	found, count := 0, 0
	ast.Inspect(functionNamed(t, file, function), func(n ast.Node) bool {
		ret, ok := n.(*ast.ReturnStmt)
		if !ok {
			return true
		}
		for _, result := range ret.Results {
			if n, ok := literalLength(result, ""); ok {
				found++
				count = n
			}
		}
		return true
	})
	if found != 1 {
		t.Fatalf("%s returns %d slice literals, and this test reads the one it states its sweep in", function, found)
	}
	return count
}

// literalLength reports how long expr is when it is a slice literal of the
// named element type, with an empty name accepting any element type.
func literalLength(expr ast.Expr, element string) (int, bool) {
	lit, ok := expr.(*ast.CompositeLit)
	if !ok {
		return 0, false
	}
	array, ok := lit.Type.(*ast.ArrayType)
	if !ok || array.Len != nil {
		return 0, false
	}
	name, ok := array.Elt.(*ast.Ident)
	if !ok {
		return 0, false
	}
	if element != "" && name.Name != element {
		return 0, false
	}
	return len(lit.Elts), true
}

// functionNamed returns the declaration of one function, failing when the file
// no longer has it.
func functionNamed(t *testing.T, file *ast.File, name string) *ast.FuncDecl {
	t.Helper()
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Recv == nil && fn.Name.Name == name {
			return fn
		}
	}
	t.Fatalf("%s holds no function called %s, which is where a registration of this package takes a cell count from",
		driverEtcdBenchFile, name)
	return nil
}

// registeredCells is the cell count one registration states.
func registeredCells(t *testing.T, name string) int {
	t.Helper()
	s, ok := Lookup(name)
	if !ok {
		t.Fatalf("no suite is registered as %s", name)
	}
	return s.Cells
}

// The names in the driver's benchmark file that decide which deployment its
// cells measure.
const (
	etcdDeploymentChooser = "benchEndpoints"
	etcdClusterVariable   = "etcdClusterVar"
	etcdSingleVariable    = "etcdAltEndpointsVar"
)

// TestTheEtcdSuitesDeclareTheDeploymentTheirCellsDial is the fourth finding of
// the closing audit, for the two suites whose cells are in another module.
//
// Two halves are decided here and the second is the one a reader should not
// take on trust. The first is that the registrations name the three members
// dev/integration defines, so a renamed service is a failure here rather than a
// refusal in the middle of a campaign. The second is that the cells prefer that
// deployment: the driver's own chooser reads its cluster variable before it
// reads either single-server one, which is what makes the cluster the
// deployment a run with `integration tests`'s environment measures. A driver
// that reordered them would leave these registrations declaring servers its
// cells no longer reach, and this is the file that would say so.
func TestTheEtcdSuitesDeclareTheDeploymentTheirCellsDial(t *testing.T) {
	want := []string{string(integration.EtcdC1), string(integration.EtcdC2), string(integration.EtcdC3)}
	if got := etcdClusterServices(); !slices.Equal(got, want) {
		t.Errorf("the registrations declare %v and dev/integration defines the cluster as %v", got, want)
	}
	for _, name := range []string{"etcdleases", "etcdbatch"} {
		s, ok := Lookup(name)
		if !ok {
			t.Fatalf("no suite is registered as %s", name)
		}
		if !slices.Equal(s.Dials, want) {
			t.Errorf("the %s suite declares %v as what its cells dial, and its rows were taken on %v", name, s.Dials, want)
		}
		if s.Backend != "" {
			t.Errorf("the %s suite names the %s backend; its cells prepare against an etcd inside the benchmark process "+
				"where no stack is reachable, so naming one would take it out of the campaign a machine with no container runs",
				name, s.Backend)
		}
	}

	file := parseDriverEtcdBench(t)
	chooser := functionNamed(t, file, etcdDeploymentChooser)
	cluster, single := identifierPosition(chooser, etcdClusterVariable), identifierPosition(chooser, etcdSingleVariable)
	switch {
	case cluster == token.NoPos:
		t.Fatalf("%s no longer reads %s, so nothing here says these suites dial a cluster at all",
			etcdDeploymentChooser, etcdClusterVariable)
	case single == token.NoPos:
		t.Fatalf("%s no longer reads %s, so this test cannot say which deployment it prefers",
			etcdDeploymentChooser, etcdSingleVariable)
	case cluster > single:
		t.Errorf("%s reads %s before %s, so a run with the whole stack up measures a single server and these registrations "+
			"declare three members it never opened", etcdDeploymentChooser, etcdSingleVariable, etcdClusterVariable)
	}
}

// identifierPosition is where a function first mentions a name, or NoPos when
// it does not mention it at all.
//
// The position is what the order is read from: the chooser is a sequence of
// attempts and the one written first is the one a run with every variable set
// takes.
func identifierPosition(fn *ast.FuncDecl, name string) token.Pos {
	at := token.NoPos
	ast.Inspect(fn, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok || id.Name != name {
			return true
		}
		if at == token.NoPos || id.Pos() < at {
			at = id.Pos()
		}
		return true
	})
	return at
}
