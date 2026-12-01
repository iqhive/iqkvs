package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/machine"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// This file is the A/B the bench-pr job runs on a pull request, and it answers
// one question: did this change alter what the sentinel suite measures, on a
// machine nobody can gate on.
//
// It is a command of its own rather than a mode of the run command because it
// produces no artifact. A run records a campaign: a machine profile, a
// manifest, a load window, the pinned backends and a summary that later runs
// merge into. None of that belongs to a pull request on a hosted runner, whose
// figures the design forbids anybody to quote, and a run
// command that wrote them into a results directory would be putting a number
// nobody may cite where a reader goes looking for numbers they may.
//
// # Why the rounds are interleaved
//
// the benchmark policy concluded that on these machines a number from one run cannot be
// compared with a number from another, which is why the driver bake-off puts
// every arm in one process: within one process the two arms share the
// scheduler, the page cache, the frequency the machine settled at and the
// minute of the hour, so what differs between them is the code.
//
// Two commits cannot be put in one process, because the two arms are two
// different programs built from two different trees. Alternating rounds is the
// second best thing. The base's suite runs, then the tree's, then the base's
// again, and the order of the two within a round swaps each time, so a machine
// that drifts over the life of the job drifts through both arms rather than
// through one of them. The swap is what makes the cancellation first order: a
// drift that is linear in time lands equally in both arms only when each arm
// has held the earlier slot as often as the later one, which an even number of
// rounds gives and an odd number does not quite.
//
// What it does not fix, and the report says so as well:
//
//   - The arms are still two processes, so anything that belongs to a process
//     rather than to the code is charged to whichever arm ran in it: the
//     address space it was given, the state of the caches the previous process
//     left behind, a neighbour that arrives during one arm's slot and leaves
//     before the other's.
//   - It does not make the machine quiet. The interval around each figure is
//     whatever the runner's noise is, and the benchmark policy found that interval wide
//     enough on a dedicated box to pass a large slowdown, so a difference here
//     is a reason to go and measure on a machine that can decide rather than a
//     finding of its own.
//   - It cancels drift, not a step. A machine that changes state once, halfway
//     through the job, gives that change wholly to whichever arm was running,
//     and no ordering of two arms can separate that from a change in the code.
//
// # What it may conclude
//
// It reports and does not gate, which is the whole reason the bench-pr job
// exists in the shape it does. The command exits non-zero only when it could
// not do its job: a base that does not resolve, an archive that fails, a suite
// run that fails, or two runs that did not measure the same set of cells. A
// difference in timing is the output and never the exit status, because a job
// that failed both for a fault and for a finding would teach its readers that
// a red tick means the archive broke again.
//
// Those four are not one kind of thing, and the report they write says which
// kind this was. A base that does not resolve and an archive that fails are
// this job's machinery and nobody's change. A suite run that did not finish is,
// on the arm built from the pull request's own tree, most often the branch
// itself rather than the runner. Two sides that measured different cells is
// the change too where the two compiled different source, and it is a third
// story rather than a second reading of the one above it, because nothing
// failed and there is no tail of a failed run to be sent to read. See
// [abFault] and [renderABFailure].
//
// What the report says first is neither: it is whether the two arms compiled
// the same program at all, which on most pull requests they did. See
// [abWhatDiffers].
//
// Allocations are the exception the job's own comment names, and this command
// treats them as one. See [abCountedSection] for what it does about them and
// why it still does not fail.
//
// # Getting the base's code
//
// 'git archive <ref> | tar -x -C <dir>' materialises a commit into a directory
// and touches nothing else: not the working tree, not the index, not the list
// of worktrees. That matters because this command runs while somebody's
// changes are in the tree, and a checkout or a worktree add would be this
// program editing the thing it is measuring.
//
// The whole tree is archived rather than the development module alone, and the
// workspace is then pinned per arm. Both halves of that are load bearing.
// dev/go.mod replaces the root module with ../ and go.work names the root and
// every driver module by relative path, so an extraction of dev/ by itself
// would leave both dangling; the go command would then walk up out of the
// extraction directory looking for a workspace, find the working tree's, and
// build the base arm against the tree it is meant to be compared with, which
// is a wrong answer that looks exactly like a right one. Archiving the whole
// tree gives the extraction its own go.work with every path it names present
// underneath it. GOWORK is set explicitly all the same, to each arm's own
// workspace file, because the search that would climb out of the extraction is
// not the only way to reach the wrong tree: an operator or a job with GOWORK
// exported in the environment reaches it without any search at all. A tree
// with no go.work at all is run with GOWORK=off, since a workspace found above
// such an extraction is the wrong one by definition.

// abReportFile is what the comparison is written to, and it is the name the
// bench-pr job posts as a pull request comment.
//
// It is not [benchstatFile], which is the artifact file design section
// 28 names and which the compare command writes beside a campaign's figures.
// This one is a comment on a pull request, in Markdown because that is what a
// comment is rendered as, and it is nobody's artifact: the run behind it wrote
// no results directory and its figures may not be quoted.
const abReportFile = "benchstat.md"

// abDefaultRounds is how many times each arm runs when nothing says otherwise.
//
// It is even because the order of the two arms swaps between rounds, and only
// an even number leaves each arm holding the earlier slot as often as the
// later one. Four of them at the sentinel suite's projection is a job of well
// under a minute of measurement, which is what a check on every pull request
// touching a Go file has to cost.
const abDefaultRounds = 4

// abCalibrationSuite is the suite the bench-pr job runs, and the one this
// command defaults to.
//
// It is named here as well as registered there because the report says one
// thing about it that is not true of a suite in general: the sentinel package
// imports nothing from this repository, so a difference in what it allocates
// cannot have come from the library and means the calibration workload itself
// moved. That is worth telling a reader, and the benchmark policy is what it costs.
const abCalibrationSuite = "sentinel"

// abArm is one side of the comparison: a tree, and everything its runs of the
// suite produced.
type abArm struct {
	// Label is what the report calls this arm.
	Label string
	// Root is the top of the tree this arm was built from, which is the
	// working tree for one arm and the extraction of a commit for the other.
	// It is what tells a source file of this repository apart from one of the
	// toolchain or the module cache, which is the whole of what
	// [abSourceOf] has to decide.
	Root string
	// Dir is the development module directory the suite is run from.
	Dir string
	// Workspace is the GOWORK value this arm's runs are given, which is the
	// arm's own go.work or "off". The file comment says why it is pinned.
	Workspace string
	// Revision is the commit this arm measured, as far as it is known, and
	// Dirty says whether the tree it came from had uncommitted changes. A
	// dirty tree is the ordinary case for one of the two arms here, because
	// the thing being measured is somebody's change, so it is recorded beside
	// the commit rather than treated as the fault a campaign treats it as.
	Revision string
	Dirty    bool
	// Raw is every round's benchmark output, concatenated. The parser reads a
	// stream of benchmark lines and ignores everything else, so the rounds
	// aggregate into one set of samples per cell exactly as a suite run at a
	// higher count would.
	Raw bytes.Buffer
	// Runs is how many times this arm ran the suite through to the end. A run
	// that did not finish is not one of them, which is why [ab.interleave]
	// counts after the run's error is examined rather than before it: the
	// failure report's one bullet about how far the job got is written from
	// this field, and counting first made that bullet say the arm which had
	// just broken had run successfully.
	//
	// Elapsed is what this arm's runs cost, which is the part of the job's wall
	// clock it is responsible for, and a run that failed is counted into it
	// because the job spent that time whether or not it got a figure for it.
	Runs    int
	Elapsed time.Duration
}

// abArmAt is the side of the comparison whose tree has its top at root.
//
// Its module directory and its workspace are both spelled from root. The go
// command holds the directory it runs in against the modules the workspace
// names, comparing them as paths, so a directory reached one way and a
// workspace named another are in two different places to it, and it refuses to
// build. The tree's module directory used to be found from where this process
// runs, as the run command finds it. That follows a symbolic link the shell
// came through, and git, which the root comes from, does not.
//
// The root is made absolute first. -work is the operator's own path and may be
// relative, and the go command takes GOWORK only as an absolute path. Where the
// working directory cannot be had, the path stays as given and the go command
// says what is wrong with it.
func abArmAt(label, root string) *abArm {
	if abs, err := filepath.Abs(root); err == nil {
		root = abs
	}
	return &abArm{Label: label, Root: root, Dir: filepath.Join(root, "dev"), Workspace: workspaceOf(root)}
}

// ab is one comparison, and is also what its report is rendered from.
type ab struct {
	Out         string
	Suite       suites.Suite
	Projection  suites.Projection
	Rounds      int
	BaseRef     string
	Machine     machine.Profile
	MachineName string
	Base        *abArm
	Tree        *abArm
	// Source is whether the two arms compiled the same program, and it is the
	// first thing the report says. [abWhatDiffers] says why it comes first.
	Source abDifference
}

// abFault is which story the failure report tells.
//
// It exists because the failure report's first sentence sends a reader
// somewhere, and there are three places to send them. A base that does not
// resolve or an archive that will not unpack is this job's own machinery, and
// the author of the pull request can do nothing about it. A suite that was
// built from this tree and did not finish is, on a pull request, most often
// the branch's own code failing to build or its benchmark panicking, and a
// reader sent to look at the runner for that has been sent the wrong way.
//
// The third is the change's as well, and it is not that story. Two sides that
// built, ran to the end and measured different sets of cells have nothing that
// failed: there is no broken build, no panic, and no tail of a failed run in
// the log to be sent to read. Telling that author to go and read a tail that
// does not exist wastes their day as surely as sending them to the runner
// would, which is why it is a value of its own rather than a second reading of
// [faultChange]. See [renderABFailure].
type abFault int

const (
	// faultRunner is this job's own machinery.
	faultRunner abFault = iota
	// faultChange is a run of the suite built from the tree under test that
	// did not finish.
	faultChange
	// faultCells is two sides that both ran and did not measure the same set
	// of cells, where what the two compiled says the change is what moved the
	// set. See [ab.comparison].
	faultCells
)

// abCmd runs the suite at a base commit and at the working tree, interleaved,
// and writes the comparison.
func abCmd(args []string) {
	fs := flag.NewFlagSet("ab", flag.ExitOnError)
	baseRef := fs.String("base", "", "the revision to measure against, for example a base commit of a pull request (required)")
	name := fs.String("suite", abCalibrationSuite, "the suite to run on both sides")
	rounds := fs.Int("rounds", abDefaultRounds, "how many times each side runs; the two alternate, so an even number keeps them balanced")
	out := fs.String("out", "", "where to write the comparison; the repository root's "+abReportFile+" when this is empty")
	work := fs.String("work", "", "where to extract the base commit; a temporary directory, removed afterwards, when this is empty")
	machineName := fs.String("machine", "", "what to call the machine in the report; this machine's host name when empty")
	_ = fs.Parse(args)

	// The repository, the report's path and the machine are settled before
	// anything is checked, because every way out of this command from here on
	// writes the report: the job posts that file whatever happened, and a
	// refusal that wrote nothing would be the silent absence this command's
	// whole design says a reader will never be given. The flag package's own
	// parse errors are the one exception left, and they cannot be helped,
	// since a command line that did not parse is one whose -out is unknown.
	root, rootErr := repoRoot()
	r := ab{Out: abOutPath(*out, root), Rounds: *rounds, BaseRef: *baseRef, MachineName: abMachineName(*machineName)}
	r.Machine = machine.Capture(r.MachineName, "the machine a pull request happened to be checked on")

	if rootErr != nil {
		r.fail(rootErr)
	}
	if *baseRef == "" {
		r.failWith(2, errors.New("-base is required, and names the revision this tree is compared with"))
	}
	if *rounds < 1 {
		r.failWith(2, fmt.Errorf("-rounds is %d, and a comparison needs at least one round of each side", *rounds))
	}
	if *rounds > abMaxRounds {
		r.failWith(2, fmt.Errorf("-rounds is %d and at most %d may be asked for; the budget below refuses far fewer than that for any real suite, "+
			"so a count above this one is a typing mistake rather than a comparison anybody wants costed", *rounds, abMaxRounds))
	}
	s, ok := suites.Lookup(*name)
	if !ok {
		r.fail(fmt.Errorf("no suite named %q; 'iqkvs-bench suites' lists every one", *name))
	}
	r.Suite = s

	// The cost comes next, before anything is extracted or measured, for the
	// reason the run command projects before it makes a directory: a
	// comparison nobody can afford should cost nothing to refuse.
	projection, err := suites.Project(s)
	if err != nil {
		r.fail(fmt.Errorf("the suite cannot be projected, so it is not run: %w", err))
	}
	r.Projection = projection
	if err := abAffordable(projection, *rounds); err != nil {
		r.fail(err)
	}

	baseCommit, err := resolveRef(root, *baseRef)
	if err != nil {
		r.fail(err)
	}
	treeCommit, dirty := revision()

	dir := *work
	if dir == "" {
		dir, err = os.MkdirTemp("", "iqkvs-ab-")
		if err != nil {
			r.fail(fmt.Errorf("the base commit needs somewhere to be extracted to: %w", err))
		}
		// Not on the way out through fail, which exits the process: an
		// extraction that produced a failure is the thing somebody has to look
		// at, and a temporary directory of a few megabytes is a cheap thing to
		// leave behind once for that.
		defer os.RemoveAll(dir)
	}
	if err := extract(root, baseCommit, dir); err != nil {
		r.fail(err)
	}

	r.Base = abArmAt("the base", dir)
	r.Base.Revision = baseCommit
	r.Tree = abArmAt("this tree", root)
	r.Tree.Revision, r.Tree.Dirty = treeCommit, dirty

	// Before the measurement rather than after it, because this is what says
	// how the measurement is to be read and because a reader of the job's log
	// deserves it there too. It is not fatal when it cannot be answered: the
	// figures are still worth having, and the report says plainly that this
	// part of it is missing.
	r.Source = abCompare(abSourceOf(r.Base, s), abSourceOf(r.Tree, s))
	fmt.Fprintf(os.Stderr, "iqkvs-bench ab: %s\n", abSourceLine(r.Source))

	fmt.Fprintf(os.Stderr, "iqkvs-bench ab: %s at %s against this tree, %d round(s) of each, projected at %v of measurement on %s\n",
		s.Name, short(baseCommit), *rounds, abTotal(projection, *rounds).Round(time.Second), r.MachineName)

	r.interleave()

	c, fault, err := r.comparison()
	if err != nil {
		r.failAs(fault, err)
	}
	if err := writeAtomic(r.Out, renderAB(r, c)); err != nil {
		r.fail(err)
	}
	fmt.Printf("iqkvs-bench ab: %d cell(s) compared over %d round(s) of each side, %d counted difference(s); wrote %s\n",
		len(c.Paired), *rounds, len(countedFigures(c)), r.Out)
}

// abOutPath is where the report goes.
//
// The default is the repository root's report file rather than the working
// directory's, and .gitignore covers exactly that path. Both halves matter,
// and for one reason: revision() counts an untracked file as a dirty tree, so
// a report left behind by one local run would make every later iqkvs-bench
// command record its artifact as measured on a tree nobody can name. That is
// the defect the capability matrix had to be re-captured for, where four
// descriptor captures all recorded a commit and the words "tree not clean",
// and a comparison that is nobody's artifact has no business causing it.
//
// .gitignore covers the temporary [writeAtomic] writes beside it as well, and
// that is the same defect rather than a tidiness. The temporary is left behind
// by a process killed before the rename, which is what happens every time
// somebody interrupts a comparison while it is measuring, and an untracked
// file is an untracked file whatever its name.
//
// A path given on the command line is the operator's own and is taken as it
// is, including whatever it leaves beside itself.
func abOutPath(flagValue, root string) string {
	switch {
	case flagValue != "":
		return flagValue
	case root != "":
		return filepath.Join(root, abReportFile)
	default:
		return abReportFile
	}
}

// abSourceLine is the source comparison in one line, for the job's log and for
// a failure report, which is written on paths that stop before the comparison
// is attempted at all. The zero value is one of those paths and says so.
func abSourceLine(d abDifference) string {
	switch {
	case !d.Established && d.Why == nil:
		return "what the two sides compile was not established, because this stopped before either side was prepared"
	case !d.Established:
		return "whether the two sides compile the same source could not be established: " + d.Why.Error()
	case d.Differs:
		return fmt.Sprintf("the two sides compile different programs: %d source file(s) and %d module or workspace file(s) of this repository differ",
			len(d.Changed), len(d.ChangedBuild))
	default:
		return fmt.Sprintf("the two sides compile the same program: %d source file(s) of this repository and the %d file(s) that decide how they are compiled, identical on both",
			d.Files, d.Build)
	}
}

// abListFormat is what 'go list' is asked to print, one package at a time.
//
// A P line opens a package and gives its import path, the directory it was
// found in and the module it belongs to. The M line that follows names that
// module's go.mod, and the F lines name the package's source files. The
// directory is on the P line because it is what decides whether the files
// below it are this repository's, and the module path and version are there
// because a package outside the tree is identified by which version of what it
// is rather than by its contents.
//
// The M line is what carries [abSource.Build]. A package's own bytes say what
// it means and its module's go.mod says how it is compiled, and a go.mod is
// not among a package's files, so it has to be asked for separately. Both go
// through {{with .Module}} because a package of the standard library has no
// module and a template that assumed one would print an empty path for every
// one of them.
const abListFormat = "P\t{{.ImportPath}}\t{{.Dir}}\t{{with .Module}}{{.Path}}@{{.Version}}{{end}}\n" +
	"{{with .Module}}M\t{{.GoMod}}\n{{end}}" +
	"{{range .GoFiles}}F\t{{.}}\n{{end}}" +
	"{{range .CgoFiles}}F\t{{.}}\n{{end}}" +
	"{{range .SFiles}}F\t{{.}}\n{{end}}" +
	"{{range .EmbedFiles}}F\t{{.}}\n{{end}}" +
	"{{range .TestGoFiles}}F\t{{.}}\n{{end}}" +
	"{{range .XTestGoFiles}}F\t{{.}}\n{{end}}" +
	"{{range .TestEmbedFiles}}F\t{{.}}\n{{end}}" +
	"{{range .XTestEmbedFiles}}F\t{{.}}\n{{end}}"

// abSource is what one arm compiles.
type abSource struct {
	// Files maps every source file of the closure that lives inside this
	// arm's own tree, named relative to the top of that tree, to the hash of
	// its contents. Naming them relatively is what lets the two arms be
	// compared at all, since one of them is an extraction under a temporary
	// directory and the other is the working tree. The names have forward
	// slashes on every platform, as [abTree] explains.
	Files map[string]string
	// Build is every file of this arm's own tree that decides how those
	// sources are compiled rather than what they say: the go.mod of each module
	// of the closure that lives in the tree, and the tree's own go.work. They
	// are named relative to the top of the tree for the same reason the sources
	// are.
	//
	// They are here because a fingerprint over source files alone answers a
	// narrower question than the report asks. A go.mod carries the language
	// version the package is compiled at, the toolchain line, a godebug
	// directive that changes what the compiled program does at run time, and
	// every replace and exclude that decides which bytes a dependency resolves
	// to; a go.work does the same for the whole workspace and decides which
	// modules take part in it at all. A change to any of those alters the
	// compiled program without altering a line of Go, and a report that said in
	// bold that the two sides compiled the same program would then be stating
	// the one thing it must never get wrong.
	//
	// The go.sum and go.work.sum beside them are deliberately not here. They
	// decide whether a build may proceed rather than what it produces, and the
	// two arms take their dependencies from one module cache on one machine, so
	// a sum file cannot make one version resolve to different bytes on the two
	// sides; a sum that disagreed with the cache stops that arm's run loudly
	// instead, which is a failure this command already has a report for. Against
	// that, they are files the go command maintains for itself and may write
	// during either arm's own listing, which would report a difference that is
	// not one, on every run, in whatever environment first provoked it.
	Build map[string]string
	// External is every package of the closure that lives outside the tree,
	// as its import path and the module version it came from. The contents of
	// those are not read: they are the toolchain and the module cache, the two
	// arms are built by the one toolchain on the one machine, and a dependency
	// that moved shows up here as a different version rather than as different
	// bytes.
	External []string
	// Fingerprint is all of the above in one hash, which is what the two arms
	// are compared by.
	Fingerprint string
	// Err is why none of it was established, where it was not.
	Err error
}

// abSourceOf establishes what an arm compiles, by asking that arm's own tree.
//
// This is the question finding out whether the two arms differ turns on, and
// it is asked rather than assumed. The suite the bench-pr job runs by default
// imports nothing from this repository, so a reader could reason that a pull
// request touching only the library gives both arms the same program; but a
// pull request that does touch the suite, and a suite that does import the
// library, are both ordinary things, and a report that assumed its way to the
// answer would state the wrong one confidently on exactly the pull requests
// where it matters.
//
// The closure is the test binary's rather than the package's, because the
// benchmarks live in the test files and a suite whose _test.go files changed
// is a suite that changed. The build tags are passed as the run passes them,
// so what is listed is what is compiled and not a neighbouring configuration
// of it.
//
// What is read is the closure's source files and, separately, the module and
// workspace files that decide how those sources are compiled. See
// [abSource.Build] for why the second of those is not optional: the two arms
// can hold identical Go and still compile different programs, and the report
// says the opposite in bold.
func abSourceOf(arm *abArm, s suites.Suite) abSource {
	args := []string{"list", "-deps", "-test", "-f", abListFormat}
	if len(s.BuildTags) > 0 {
		args = append(args, "-tags", strings.Join(s.BuildTags, ","))
	}
	args = append(args, s.Package)

	var stdout, stderr bytes.Buffer
	cmd := goCommand(context.Background(), arm.Dir, []string{"GOWORK=" + arm.Workspace}, args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return abSource{Err: fmt.Errorf("the packages %s compiles at %s could not be listed, so what the two sides compile cannot be compared: %w: %s",
			s.Name, arm.Label, err, strings.TrimSpace(string(tail(stderr.Bytes(), 3))))}
	}

	tree := abTreeOf(arm.Root)
	files, build, external := map[string]string{}, map[string]string{}, map[string]bool{}
	dir, inTree := "", false
	for line := range strings.SplitSeq(stdout.String(), "\n") {
		kind, rest, ok := strings.Cut(line, "\t")
		if !ok {
			continue
		}
		switch kind {
		case "P":
			importPath, rest, _ := strings.Cut(rest, "\t")
			pkgDir, module, _ := strings.Cut(rest, "\t")
			_, inTree = tree.within(pkgDir)
			dir = pkgDir
			if !inTree {
				external[importPath+" from "+orNone(module)] = true
			}
		case "M":
			// The go.mod of a module of this repository. A module outside it is
			// skipped here and identified by its version on the P line instead,
			// for the reason the contents of its packages are not read either: it
			// comes out of the module cache the two arms share.
			abRecordBuildFile(tree, build, rest)
		case "F":
			if !inTree {
				continue
			}
			// A file is usually named relative to its package's directory,
			// and sometimes is not: the generated main of a test binary is an
			// absolute path in the build cache, which belongs to neither tree
			// and is written afresh by whichever arm ran last. So the path is
			// resolved first and then held to the arm's own tree, rather than
			// the package's directory being taken as proof of where its files
			// are.
			path := rest
			if !filepath.IsAbs(path) {
				path = filepath.Join(dir, path)
			}
			rel, ok := tree.name(path)
			if !ok {
				continue
			}
			// A package is listed once per test binary it takes part in, so
			// the same file arrives more than once and the map collapses the
			// repeats. A file that cannot be read is recorded as unreadable
			// rather than skipped, because a file missing from one side and
			// skipped on the other would make two different trees compare
			// equal, which is the one answer this must never give.
			if _, seen := files[rel]; seen {
				continue
			}
			b, err := os.ReadFile(path)
			if err != nil {
				files[rel] = "unreadable: " + err.Error()
				continue
			}
			files[rel] = hex.EncodeToString(sumOf(b))
		}
	}

	// The workspace is read by name rather than from arm.Workspace, which is
	// "off" where the tree has none. A workspace that only one of the two arms
	// has is precisely the difference this must catch, and a value of "off"
	// carries no path to read.
	abRecordBuildFile(tree, build, filepath.Join(arm.Root, "go.work"))

	src := abSource{Files: files, Build: build, External: slices.Sorted(maps.Keys(external))}
	h := sha256.New()
	for _, rel := range slices.Sorted(maps.Keys(files)) {
		fmt.Fprintf(h, "file\t%s\t%s\n", rel, files[rel])
	}
	for _, rel := range slices.Sorted(maps.Keys(build)) {
		fmt.Fprintf(h, "build\t%s\t%s\n", rel, build[rel])
	}
	for _, pkg := range src.External {
		fmt.Fprintf(h, "package\t%s\n", pkg)
	}
	src.Fingerprint = hex.EncodeToString(h.Sum(nil))
	return src
}

// abRecordBuildFile records one file that decides how an arm's sources are
// compiled, if that file belongs to the arm's own tree.
//
// A file that is not there is recorded as absent rather than left out, for the
// reason a source file that cannot be read is recorded as unreadable: a
// go.work that one side has and the other does not is a difference between the
// two programs, and a map that simply omitted it would make the two sides
// compare equal. Equal is the one answer this must never give wrongly.
func abRecordBuildFile(tree *abTree, into map[string]string, path string) {
	rel, ok := tree.name(path)
	if !ok {
		return
	}
	// A module is named once per package of it, and the workspace is looked
	// for after every package has been read, so the same path arrives more
	// than once and the first reading of it stands.
	if _, seen := into[rel]; seen {
		return
	}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		into[rel] = "absent"
	case err != nil:
		into[rel] = "unreadable: " + err.Error()
	default:
		into[rel] = hex.EncodeToString(sumOf(b))
	}
}

// sumOf is the hash of some bytes, as this comparison identifies a file by.
func sumOf(b []byte) []byte {
	sum := sha256.Sum256(b)
	return sum[:]
}

// abTree decides which of the paths go list prints belong to one arm's tree,
// and names those files the way the two arms are compared by them.
//
// The tree's root and the paths held against it come from different programs,
// which write the same directory differently. git gives the working tree's
// root with forward slashes on every platform, and go list writes a directory
// the way the platform does, so on Windows the two never matched as strings.
// No file of the repository was then counted as part of this tree's side,
// while the base, extracted under a temporary directory in the platform's
// spelling, kept all of its own. Every comparison came out as two different
// programs, with each file of the repository the suite compiles named as
// changed, whatever the change touched. A symbolic link above a tree strips it
// of its files the same way on any platform: where go list cannot tell how the
// directory it runs in was reached, it names it by where the link points, and
// the temporary directory macOS extracts the base into is behind one. So the
// root and every directory held against it are first brought to one spelling:
// absolute, clean and with links followed, which on Windows also settles short
// names and the case of the drive letter.
//
// The names are written with forward slashes on every platform. They are
// compared, hashed into the fingerprint and printed in the report, and git, out
// of which the base is extracted, names files that way. A name that depended on
// the platform would make one change read differently on two machines.
type abTree struct {
	root string
	// dirs holds every directory already brought to that spelling. A package's
	// directory arrives once per test binary it takes part in, and following
	// links costs a system call for every element of the path.
	dirs map[string]string
}

// abTreeOf is the tree whose top is root. An empty root holds nothing.
func abTreeOf(root string) *abTree {
	t := &abTree{dirs: map[string]string{}}
	if root != "" {
		t.root = t.resolve(root)
	}
	return t
}

// resolve is a directory in the one spelling every directory of an arm is
// compared in. A directory whose links cannot be followed, such as one that
// does not exist, keeps its absolute and clean spelling, which is as near to
// that one as can be had without it.
func (t *abTree) resolve(dir string) string {
	if done, ok := t.dirs[dir]; ok {
		return done
	}
	resolved, err := filepath.Abs(dir)
	switch {
	case err != nil:
		resolved = filepath.Clean(dir)
	default:
		if linked, err := filepath.EvalSymlinks(resolved); err == nil {
			resolved = linked
		}
	}
	t.dirs[dir] = resolved
	return resolved
}

// within names a directory relative to the top of the tree, in the platform's
// own spelling, and says whether it is in the tree at all.
//
// ".." is matched as a whole element of the path, so that a sibling whose name
// starts with the root's cannot pass for a child of it. On a temporary
// directory named after this command that is a real neighbour rather than a
// hypothetical one. An empty directory is nowhere rather than the working
// directory, which is what making it absolute would turn it into.
func (t *abTree) within(dir string) (string, bool) {
	if t.root == "" || dir == "" {
		return "", false
	}
	rel, err := filepath.Rel(t.root, t.resolve(dir))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	return rel, true
}

// name is a file of the tree as the comparison names it, and false for a file
// outside it. Only the file's directory is resolved, so a file that is itself
// a link is named by where it sits in the tree and not by where it points.
func (t *abTree) name(path string) (string, bool) {
	if path == "" {
		return "", false
	}
	dir, ok := t.within(filepath.Dir(path))
	if !ok {
		return "", false
	}
	return filepath.ToSlash(filepath.Join(dir, filepath.Base(path))), true
}

// abDifference is how the two arms' source compares, which is the first thing
// the report says.
type abDifference struct {
	// Established says whether the question was answered at all. It was not
	// when either arm could not be listed, and Why is then what stopped it.
	Established bool
	// Differs says whether the two arms compiled different programs.
	Differs bool
	// Files is how many source files of this repository the suite compiles,
	// Build is how many files of this repository decide how those sources are
	// compiled, and External is how many packages the closure takes from
	// outside the tree. All three are counted on this tree's side.
	Files    int
	Build    int
	External int
	// Changed names the source files that differ, that only the base has or
	// that only this tree has, and ChangedBuild names the same for the module
	// and workspace files. They are kept apart because the report says
	// different things about the two: a source file that differs is a change to
	// what the program says, and a go.mod or a go.work that differs is a change
	// to how the same words are compiled, which a reader shown one list would
	// have to guess between.
	//
	// Both are empty on a difference that is outside the tree, which is a
	// dependency resolving differently on the two sides.
	Changed      []string
	ChangedBuild []string
	Why          error
}

// abCompare works out whether the two arms compiled the same program.
func abCompare(base, tree abSource) abDifference {
	switch {
	case base.Err != nil:
		return abDifference{Why: base.Err}
	case tree.Err != nil:
		return abDifference{Why: tree.Err}
	}
	return abDifference{
		Established:  true,
		Differs:      base.Fingerprint != tree.Fingerprint,
		Files:        len(tree.Files),
		Build:        len(tree.Build),
		External:     len(tree.External),
		Changed:      abChangedIn(base.Files, tree.Files),
		ChangedBuild: abChangedIn(base.Build, tree.Build),
	}
}

// abChangedIn names the entries of two such maps that differ, that only the
// base holds or that only this tree holds.
func abChangedIn(base, tree map[string]string) []string {
	var out []string
	for rel, sum := range tree {
		if base[rel] != sum {
			out = append(out, rel)
		}
	}
	for rel := range base {
		if _, ok := tree[rel]; !ok {
			out = append(out, rel)
		}
	}
	slices.Sort(out)
	return out
}

// abMachineName is what the report calls the machine.
//
// The host name rather than a name from [machines], because the machines
// directory names the reference machines and this is not one of them: a report
// that borrowed one of those names would be inviting a reader to look these
// figures up against a machine whose calibration exists.
func abMachineName(flagValue string) string {
	if flagValue != "" {
		return flagValue
	}
	if host, err := os.Hostname(); err == nil && host != "" {
		return host
	}
	return "an unidentified machine"
}

// abMaxRounds is the most rounds this command will take.
//
// It is not the budget. [abAffordable] is the budget, and for any suite a
// person would run it refuses a count far below this one. What this bound does
// is refuse an absurd count as absurd: a million rounds of the cheapest suite
// there could be is still hours of measurement, so nothing legitimate is lost
// above it, and somebody who typed an extra digit is told that rather than
// shown a total they then have to interpret.
//
// It used to be load bearing for the arithmetic as well, and it is not any
// more. A duration is an int64 of nanoseconds, the total of a comparison is
// the projection multiplied by twice the rounds, and a count large enough to
// carry that product past the end of an int64 wrapped it negative; a negative
// total is under every budget, so the guard whose entire purpose is to refuse
// an unaffordable comparison before anything is extracted waved it through.
// Keeping the callers below a bound made that safe only as long as every
// caller stayed below it, which is a property of the callers rather than of
// the arithmetic. [abTotal] now saturates at every input it can be given, so
// the arithmetic holds on its own and this bound is left doing the one thing
// it says it does.
const abMaxRounds = 1_000_000

// abTotal is what the whole comparison spends: both arms, every round.
//
// It saturates rather than wrapping at every round count an int can hold,
// including the ones no caller here passes it. The caller is either a guard
// deciding whether the comparison is affordable or a message telling somebody
// what it would cost, and for both of those the honest answer to a total that
// does not fit is the largest duration there is. See [abMaxRounds] for what
// went wrong when it wrapped instead.
//
// The doubling is guarded as well as the multiplication. It used to be done
// first and tested afterwards, so the check caught a projection too large to
// multiply by and missed a round count too large to double: above half the
// largest int64 the doubling itself wrapped negative, the test that followed
// compared a negative number and passed, and the function returned a negative
// duration from the line whose whole purpose was to prevent one. No live
// caller could reach it, because both of them refuse a count above
// [abMaxRounds] first, so what was wrong was the promise rather than the
// behaviour. A promise that holds only because of where it happens to be
// called from is one the next caller breaks.
func abTotal(p suites.Projection, rounds int) time.Duration {
	if rounds <= 0 || p.Duration <= 0 {
		return 0
	}
	if int64(rounds) > math.MaxInt64/2 {
		return time.Duration(math.MaxInt64)
	}
	runs := int64(rounds) * 2
	if runs > math.MaxInt64/int64(p.Duration) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(runs) * p.Duration
}

// abAffordable refuses a comparison that costs more than one suite may.
//
// The bound is the suite budget rather than the job's timeout because the
// budget is the repository's own ceiling on what a measurement may cost, and a
// comparison is measurement however many times it repeats. It is what stops a
// suite the sentinel's size from being asked for a hundred rounds, and what
// stops the command being pointed at a suite that takes a quarter of an hour
// on its own and then run twice.
func abAffordable(p suites.Projection, rounds int) error {
	// Ahead of the projection's own verdict, because a round count this command
	// will not accept is refused for being that rather than for what it would
	// cost. It is no longer ahead of it for the arithmetic's sake: [abTotal]
	// saturates at every input, so a count above this bound would be costed
	// correctly rather than wrapped, and it is still refused because a count
	// that large is a mistake and saying so is more use than a total of the
	// largest duration there is.
	if rounds > abMaxRounds {
		return fmt.Errorf("%d round(s) of each side is more than the %d this command takes; "+
			"the budget refuses far fewer than that for any real suite, so a count above it is a mistake rather than a comparison to be costed",
			rounds, abMaxRounds)
	}
	if p.OverBudget() {
		return fmt.Errorf("the suite projects to %v, over the %v one suite may take, so it is not run twice; "+
			"'iqkvs-bench budget' shows every suite against that budget",
			p.Duration.Round(time.Second), harness.SuiteBudget)
	}
	if total := abTotal(p, rounds); total > harness.SuiteBudget {
		return fmt.Errorf("%d round(s) of %v on each side projects to %v, over the %v one suite may take; "+
			"a comparison is a measurement however often it repeats, so ask for fewer rounds",
			rounds, p.Duration.Round(time.Second), total.Round(time.Second), harness.SuiteBudget)
	}
	return nil
}

// abOrder is which arm runs first in a round.
//
// The order swaps between rounds so that each arm holds the earlier slot of a
// round as often as the later one, which is what makes the cancellation of a
// drift first order: the earlier slot of a round is the colder machine, the
// fuller page cache or whatever else the round's first run is subject to, and
// an arm that always held it would carry that as a difference from the other.
// Over an odd number of rounds it does not come out even, and the arm that
// went first in the first round has held the earlier slot once more than the
// other, which is why the default is even.
func abOrder(round int, base, tree *abArm) []*abArm {
	if round%2 == 0 {
		return []*abArm{tree, base}
	}
	return []*abArm{base, tree}
}

// abSequence is the order the arms actually ran in, as the report prints it.
//
// It is rendered from [abOrder] rather than written out, because a sentence
// that describes the alternation is a second copy of the rule and the two
// copies part company the first time one of them is corrected. At one round
// there is no alternation at all, and a report that said there was would be
// describing a run that did not happen.
func abSequence(rounds int) string {
	var out []string
	for round := 1; round <= rounds; round++ {
		if len(out) >= abNamedRuns {
			out = append(out, "and so on")
			break
		}
		for _, arm := range abOrder(round, &abArm{Label: "base"}, &abArm{Label: "tree"}) {
			out = append(out, arm.Label)
		}
	}
	if len(out) == 0 {
		return "nothing"
	}
	return strings.Join(out, ", ")
}

// abNamedRuns is how many runs the sequence names before it abbreviates.
//
// It is twice [abDefaultRounds], so that the ordinary run prints its order
// whole and a reader can check the claim about it against the thing itself. A
// run asked for many more rounds than the default is abbreviated, because a
// report that printed forty of them would be spending a reader's attention on
// a pattern they had already seen.
const abNamedRuns = 2 * abDefaultRounds

// abWhyTheOrder says what that order does and does not buy, which depends on
// the count in a way the default hides.
//
// At the even default each side holds the earlier slot of a round as often as
// the later one, and that is the whole point of the swap. At one round nothing
// swapped and nothing alternated. At any other odd count the swap happened but
// did not come out even, and one side held the earlier slot once more than the
// other. Saying "the order swapped and the sides alternated" in all three
// cases would be false in two of them.
func abWhyTheOrder(rounds int) string {
	switch {
	case rounds <= 0:
		return "No round ran, so there is nothing to say about the order."
	case rounds == 1:
		return "One round, so nothing alternated and nothing swapped. The earlier slot of a\n" +
			"round is the colder machine and the emptier cache, and the base held it here,\n" +
			"so anything the machine did between the two runs is charged whole to this\n" +
			"tree. Two rounds or more is what the swap needs to cancel a drift, and an even\n" +
			"number is what makes the cancellation come out even."
	case rounds%2 == 0:
		return fmt.Sprintf("The order swapped between rounds, and over %d of them it came out even: each\n"+
			"side held the earlier slot of a round %d time(s). That is what makes the\n"+
			"cancellation of a drift first order, because a drift that is linear in time\n"+
			"then lands equally in both sides rather than in whichever one always went\n"+
			"first.", rounds, rounds/2)
	default:
		return fmt.Sprintf("The order swapped between rounds, but %d is odd and so it did not come out\n"+
			"even: the base held the earlier slot of a round %d time(s) and this tree held\n"+
			"it %d time(s). The earlier slot is the colder machine and the emptier cache,\n"+
			"so whatever that is worth is charged to the side that held it the once more.\n"+
			"An even number of rounds is what avoids this, and is the default.",
			rounds, rounds/2+1, rounds/2)
	}
}

// abRoundNote is the same thing in one bullet, for the section that says what
// ran rather than the one that says how.
func abRoundNote(rounds int) string {
	switch {
	case rounds == 1:
		return "1. It ran both sides once, in the order base then tree. Nothing alternated and nothing swapped, which the method section below says what to make of."
	case rounds%2 == 0:
		return fmt.Sprintf("%d. Each round ran both sides once and the order swapped between rounds, so each side ran %d time(s), each held the earlier slot of a round %d time(s), and the whole comparison ran %d suite run(s).",
			rounds, rounds, rounds/2, 2*rounds)
	default:
		return fmt.Sprintf("%d, which is odd. Each round ran both sides once and the order swapped between rounds, so each side ran %d time(s) and the whole comparison ran %d suite run(s), but the base held the earlier slot of a round %d time(s) against this tree's %d.",
			rounds, rounds, 2*rounds, rounds/2+1, rounds/2)
	}
}

// interleave runs the rounds, alternating which arm goes first.
func (r ab) interleave() {
	for round := 1; round <= r.Rounds; round++ {
		for _, arm := range abOrder(round, r.Base, r.Tree) {
			fmt.Fprintf(os.Stderr, "iqkvs-bench ab: round %d of %d, %s\n", round, r.Rounds, arm.Label)
			raw, took, err := goTestIn(arm.Dir, r.Suite, []string{"GOWORK=" + arm.Workspace})
			arm.Raw.Write(raw)
			arm.Elapsed += took
			if err != nil {
				os.Stderr.Write(tail(raw, abTailLines))
				// Which arm it was decides what the report's first
				// sentence says. A suite that was built and run from
				// this tree and did not finish is, on a pull request,
				// most often the branch's own code: it failed to
				// compile, or its benchmark panicked. The base arm is
				// code that is already on the default branch, so a
				// failure there is the runner or the base itself and
				// not the change under test.
				fault := faultRunner
				if arm == r.Tree {
					fault = faultChange
				}
				r.failAs(fault, fmt.Errorf("the run of %s at %s in round %d did not finish after %v, so there is nothing to compare: %w",
					r.Suite.Name, arm.Label, round, took.Round(time.Second), err))
			}
			// After the error and not before it. See [abArm.Runs]: the bullet
			// that tells a reader how far the job got is written from this, and
			// an arm whose run had just failed was being counted as having run.
			arm.Runs++
		}
	}
}

// abTailLines is how much of a failed run's output is repeated to the job's
// log. The failure itself is usually in the last few lines, and the whole of a
// benchmark's output in a pull request's log is how a reader learns to stop
// opening it.
const abTailLines = 40

// tail returns the last few lines of some output.
func tail(b []byte, lines int) []byte {
	cut := len(b)
	for range lines {
		i := bytes.LastIndexByte(b[:cut], '\n')
		if i < 0 {
			return b
		}
		cut = i
	}
	return b[cut:]
}

// comparison pairs what the two arms measured.
//
// The cells are aggregated from every round at once rather than per round and
// then averaged: the parser takes a stream of benchmark lines, so the rounds of
// one arm are the samples of one arm, and the median and the interval are
// computed over all of them. That is what the interleaving is for, since the
// samples of each arm are then spread over the whole of the job rather than
// bunched into one part of it.
func (r ab) comparison() (comparison, abFault, error) {
	base, err := r.summaryOf(r.Base)
	if err != nil {
		return comparison{}, faultRunner, err
	}
	tree, err := r.summaryOf(r.Tree)
	if err != nil {
		return comparison{}, faultRunner, err
	}
	c, err := compare(r.Base.Label, r.Tree.Label, base, tree)
	if err != nil {
		return comparison{}, faultRunner, err
	}
	// A difference in the set of cells is a failure of this runner and not a
	// finding, because there is then no pair of figures to put beside each
	// other: the two sides measured different things and a table of the cells
	// they happen to share would be a comparison of the part nobody changed.
	if len(c.OnlyBaseline)+len(c.OnlyCurrent) > 0 {
		var sides []string
		if len(c.OnlyBaseline) > 0 {
			sides = append(sides, fmt.Sprintf("%d measured only at %s (%s)", len(c.OnlyBaseline), r.BaseRef, cellList(c.OnlyBaseline)))
		}
		if len(c.OnlyCurrent) > 0 {
			sides = append(sides, fmt.Sprintf("%d measured only in this tree (%s)", len(c.OnlyCurrent), cellList(c.OnlyCurrent)))
		}
		// Whose fault that is follows from what the two sides compiled, which
		// is the one question that separates the two readings of it. A set of
		// cells that moved between two arms built from different source is the
		// change adding or removing a benchmark, and the author is the person
		// who can act on it. The same thing between two arms built from
		// identical source is a cell that vanished from a program nobody
		// altered, which is the machine and nothing else.
		fault := faultRunner
		if r.Source.Established && r.Source.Differs {
			fault = faultCells
		}
		return comparison{}, fault, fmt.Errorf("the two sides did not measure the same cells, so there is nothing to compare: %s",
			strings.Join(sides, ", and "))
	}
	return c, faultRunner, nil
}

// summaryOf turns an arm's rounds into the shape the comparison reads.
func (r ab) summaryOf(arm *abArm) (summary.Summary, error) {
	cells, err := parse(arm.Raw.Bytes())
	if err != nil {
		return summary.Summary{}, fmt.Errorf("the output of %s could not be read: %w", arm.Label, err)
	}
	if len(cells) == 0 {
		return summary.Summary{}, fmt.Errorf("%d run(s) of %s at %s produced no benchmark line at all", arm.Runs, r.Suite.Name, arm.Label)
	}
	for i := range cells {
		cells[i].Suite = r.Suite.Name
	}
	return summary.Summary{
		Schema:  summary.Schema,
		Suite:   r.Suite.Name,
		Machine: summary.Machine{Name: r.MachineName, Provisional: r.Machine.Provisional, Caveat: r.Machine.Caveat},
		Commit:  arm.Revision,
		Cells:   cells,
	}, nil
}

// cellList names the cells in a message, at a length a message can carry.
func cellList(keys []string) string {
	const named = 5
	out := make([]string, 0, named)
	for i, key := range keys {
		if i == named {
			out = append(out, fmt.Sprintf("and %d more", len(keys)-named))
			break
		}
		out = append(out, cellID(key))
	}
	return strings.Join(out, ", ")
}

// fail writes the report that says this job could not do its job, and stops.
//
// The report is written on the way out because the job posts it as a comment
// whatever happened, and a pull request that produced no figures is the one
// whose author most needs to be told which of the two possible reasons that
// was.
func (r ab) fail(err error) { r.stop(faultRunner, 1, err) }

// failAs is [fail] for a failure whose cause is known to be the tree under
// test rather than this job's machinery. See [abFault].
//
// A cells mismatch caused by the change exits zero, and it is the one failure
// here that does. Nothing went wrong: both sides built, both sides ran, and
// the change added a benchmark or took one away, so the two sides no longer
// measure the same thing and there is nothing to put in a table. This job
// reports and never blocks, so a pull request that legitimately adds a
// benchmark must not turn it red, and the report already says in its own words
// that nothing failed. A non-zero status there would have the job and the
// comment it posts telling a reader opposite things about one event.
//
// Every other failure keeps a non-zero status, because each of them is
// something that did go wrong and that somebody has to look at.
func (r ab) failAs(f abFault, err error) {
	code := 1
	if f == faultCells {
		code = 0
	}
	r.stop(f, code, err)
}

// failWith is [fail] at the exit status a usage error takes.
//
// Two is what a command that was asked for something it does not accept exits
// with, here as everywhere else, and the distinction is worth keeping even
// though this job's own workflow never blocks on either: a person who ran the
// command by hand learns from it which kind of thing went wrong.
func (r ab) failWith(code int, err error) { r.stop(faultRunner, code, err) }

// stop is what every refusal and every failure goes out through, and it is the
// one place the report is written on the way out.
func (r ab) stop(f abFault, code int, err error) {
	if werr := writeAtomic(r.Out, renderABFailure(r, f, err)); werr != nil {
		fmt.Fprintf(os.Stderr, "iqkvs-bench ab: the failure could not be written to %s either: %v\n", r.Out, werr)
	}
	fmt.Fprintln(os.Stderr, "iqkvs-bench:", err)
	os.Exit(code)
}

// repoRoot is the working tree this command was run in.
//
// It is asked of git rather than derived from the development module's path,
// because the archive is taken from the repository and the repository is what
// knows where it starts.
//
// git writes the path with forward slashes on every platform, and everything
// that takes it from here wants the path the platform's way, so it is
// converted on the way in. [abTree] does not rely on that, since a path can
// differ in more than its separators.
func repoRoot() (string, error) {
	out, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "", fmt.Errorf("this does not look like a git working tree, and the base commit comes out of one: %w", err)
	}
	return filepath.Clean(filepath.FromSlash(strings.TrimSpace(string(out)))), nil
}

// resolveRef turns a revision into the commit it names.
//
// The ^{commit} suffix is what makes a tag or a branch resolve to a commit
// rather than to the tag object, and what makes a ref that names no commit
// fail here rather than halfway through an archive.
func resolveRef(root, ref string) (string, error) {
	cmd := exec.Command("git", "rev-parse", "--verify", ref+"^{commit}")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("%s does not name a commit in this repository, so there is nothing to compare against; "+
			"a pull request's base is present when the checkout fetched the whole history: %w", ref, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// extract materialises a commit into a directory.
//
// It writes nothing git tracks: no checkout, no index, no entry in the list of
// worktrees. The file comment says why the whole tree is taken rather than the
// development module alone.
func extract(root, commit, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("the base commit needs somewhere to be extracted to: %w", err)
	}
	// An extraction unpacks over whatever is already there and deletes
	// nothing, so a directory holding another commit would come out as neither
	// of the two: every file the older commit had and the newer one does not
	// would survive into the tree being built. A temporary directory is always
	// empty, so this is about the one somebody passed with -work.
	held, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("%s cannot be read, and it is where the base commit would go: %w", dir, err)
	}
	if len(held) > 0 {
		return fmt.Errorf("%s already holds %d entr(ies), and unpacking a commit over another one leaves a tree that is neither; "+
			"give -work a directory of its own, or leave it empty for a temporary one", dir, len(held))
	}
	archive := exec.Command("git", "archive", "--format=tar", commit)
	archive.Dir = root
	archive.Stderr = os.Stderr
	untar := exec.Command("tar", "-x", "-C", dir)
	untar.Stderr = os.Stderr

	pipe, err := archive.StdoutPipe()
	if err != nil {
		return err
	}
	untar.Stdin = pipe
	if err := untar.Start(); err != nil {
		return fmt.Errorf("the archive of %s cannot be unpacked: %w", short(commit), err)
	}
	// git's exit closes the write end, which is the end of file tar is waiting
	// for, so the archive is waited for first and the unpacking second. A tar
	// that is still running when git failed is killed rather than left to read
	// a truncated archive to its end and report success on half a tree.
	archiveErr := archive.Run()
	if archiveErr != nil {
		_ = untar.Process.Kill()
		_ = untar.Wait()
		return fmt.Errorf("%s could not be archived out of %s: %w", short(commit), root, archiveErr)
	}
	if err := untar.Wait(); err != nil {
		return fmt.Errorf("the archive of %s could not be unpacked into %s: %w", short(commit), dir, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "dev", "go.mod")); err != nil {
		return fmt.Errorf("%s was extracted into %s and has no dev module in it, so its suites cannot be run: %w", short(commit), dir, err)
	}
	return nil
}

// workspaceOf is the GOWORK value for a tree, which is its own workspace file
// or "off". The file comment says why this is pinned rather than searched for.
func workspaceOf(root string) string {
	path := filepath.Join(root, "go.work")
	if _, err := os.Stat(path); err != nil {
		return "off"
	}
	return path
}

// short is a commit as a report prints it.
func short(commit string) string {
	if len(commit) > 12 {
		return commit[:12]
	}
	return commit
}

// The two sentences in which this report refuses to call a timed difference
// anything. They are constants because they are the promise the whole job
// rests on and a test reads them back out of the rendered report: written
// inline, a line of prose rewrapped around one of them would take the promise
// out of the report and leave the test passing over the other half.
const (
	abNoVerdict = "Nothing here was gated on and nothing here is a regression."
	abNoWords   = "a regression, an improvement or a speed-up"
)

// abCommentMarker is how the bench-pr job finds the comment it posted last
// time, so that a pull request pushed ten times carries one report and not
// ten. It is an HTML comment because a pull request comment is rendered as
// Markdown and this is the only thing in Markdown that a reader never sees.
//
// The same string is written into .github/workflows/bench-pr.yml, which is
// where the search happens, and the two have to agree. A workflow cannot read
// a Go constant, so what holds them together is that a marker changed here and
// not there loses the job nothing worse than a second comment, which is the
// symptom the marker exists to prevent and is therefore the first thing
// anybody notices.
const abCommentMarker = "<!-- iqkvs-bench:ab -->"

// renderAB writes the comparison the bench-pr job posts.
func renderAB(r ab, c comparison) []byte {
	var b strings.Builder
	b.WriteString(abCommentMarker + "\n")
	fmt.Fprintf(&b, "# The %s suite, the base against this tree\n\n", r.Suite.Name)
	fmt.Fprintf(&b, "`iqkvs-bench ab` ran the `%s` suite at the base commit and at this tree,\n", r.Suite.Name)
	b.WriteString("alternating between the two, and this is the two sets of figures beside each\n")
	b.WriteString("other.\n")
	b.WriteString(abNoVerdict + "\n")
	b.WriteString("What this machine may conclude is below, and it is less than a reader of a\n")
	b.WriteString("table of percentages would assume. Read the next section before the table,\n")
	b.WriteString("because it says whether the table is about your change at all.\n\n")

	abWhatDiffers(&b, r)
	abWhatRan(&b, r)
	abWhatItDecides(&b, r)
	abCountedSection(&b, r, c)
	abTimedSection(&b, c)
	abMethod(&b, r)
	return []byte(b.String())
}

// abWhatDiffers is the first thing the report says, and on most pull requests
// it is the most important thing in it.
//
// The suite this job runs by default benchmarks a native Go map and a sync.Map
// and imports nothing from this repository. So on every pull request that does
// not touch the suite's own source, the two arms compile the same program, and
// the table further down is a measurement of this runner with a Change column
// on it. A reader who has just pushed a change and is shown a column of
// percentages will take it for a verdict on that change unless something says
// otherwise, and this section is that something.
//
// It is not an argument for deleting the job. A noise floor measured on the
// very runner and in the very minutes the pull request was tested on is worth
// having, it is what a hosted runner can honestly produce, and it is the
// figure any other figure has to be held against. It is an argument for saying
// what the thing is before showing it.
//
// Which case a run was is established from what was extracted rather than
// assumed from the suite's name: see [abSourceOf] for why a report that
// reasoned its way to the answer would state the wrong one confidently on
// exactly the pull requests where it matters.
func abWhatDiffers(b *strings.Builder, r ab) {
	b.WriteString("## Whether the two sides differ at all\n\n")
	d := r.Source
	switch {
	case !d.Established:
		b.WriteString("**This could not be established, so read the table below with that open.**\n")
		fmt.Fprintf(b, "The packages the two sides compile are listed from each side's own tree, and\nthat did not happen here: %s.\n\n", abSourceLine(d))
		b.WriteString("Which matters because the two sides are often the same program. Where the\n")
		b.WriteString("suite's own source is untouched by a change, both sides compile the same\n")
		b.WriteString("files, and the table is then this runner's spread rather than anything about\n")
		b.WriteString("the change. Nothing below can tell you which of those this run was.\n\n")

	case !d.Differs:
		b.WriteString("**The two sides compiled the same program, so the table below is not a verdict\n")
		b.WriteString("on this change.**\n")
		fmt.Fprintf(b, "%s that the `%s` suite compiles\nis byte for byte what the base commit holds.\n%s And %s it\ntakes from outside the tree resolved to the same versions on both sides.\n\n",
			abCount(d.Files, "The source file of this repository", "All %d source files of this repository"),
			r.Suite.Name,
			abCount(d.Build,
				"So is the one file of this repository that decides how those\nsources are compiled rather than what they say.",
				"So is each of the %d files of this repository that decide how\nthose sources are compiled rather than what they say."),
			abCount(d.External, "the one package", "all %d packages"))
		b.WriteString(abBoundary)
		b.WriteString("What follows is therefore this runner's own spread over two identical\n")
		b.WriteString("programs, measured on the machine this pull request happened to be tested on\n")
		b.WriteString("and in the minutes it was tested in. That is worth having and it is the\n")
		b.WriteString("number to hold any other number against: it is the size of difference this\n")
		b.WriteString("job reports for a change that did nothing whatever. A percentage in the last\n")
		b.WriteString("column below is that and no more.\n\n")

	case len(d.Changed) == 0 && len(d.ChangedBuild) == 0:
		fmt.Fprintf(b, "**The two sides compiled different programs.** No file of this repository that\nthe `%s` suite compiles differs, and neither does any file of it that decides\nhow those sources are compiled, so what moved is outside the tree: the closure\nresolved to a different package or a different module version on the two\nsides.\n\n", r.Suite.Name)
		b.WriteString("So the table below is a comparison of two programs rather than of one program\n")
		b.WriteString("with itself. What this machine may conclude from that is the section after\n")
		b.WriteString("next, and it is still less than a reader of percentages would assume.\n\n")

	default:
		b.WriteString("**The two sides compiled different programs.**\n")
		if len(d.Changed) > 0 {
			fmt.Fprintf(b, "Of the %s that the `%s` suite compiles,\n%s between the base commit and this tree:\n\n",
				abCount(d.Files, "one source file of this repository", "%d source files of this repository"),
				r.Suite.Name,
				abCount(len(d.Changed), "this one differs", "these %d differ"))
			abNameFiles(b, d.Changed)
			b.WriteString("\n")
		}
		if len(d.ChangedBuild) > 0 {
			fmt.Fprintf(b, "The module and workspace files decide how those sources are compiled rather\nthan what they say, and %s:\n\n",
				abCount(len(d.ChangedBuild), "this one differs", "these %d differ"))
			abNameFiles(b, d.ChangedBuild)
			b.WriteString("\n")
		}
		b.WriteString("So the table below is a comparison of two programs rather than of one program\n")
		b.WriteString("with itself. What this machine may conclude from that is the section after\n")
		b.WriteString("next, and it is still less than a reader of percentages would assume.\n\n")
	}
}

// abBoundary is what the claim above it covers and what it does not, and it is
// printed only where the report has just made that claim in bold.
//
// It is here because the claim used to have a hole in it. The comparison
// covered the closure's source files and the versions of the modules outside
// the tree, and nothing else, so appending a godebug directive to the
// development module's go.mod changed what the compiled program does at run
// time and left the report asserting in bold that the two sides had compiled
// the same program. The files that decide how the sources are compiled are now
// part of the comparison, which is the right way to close that, and this
// paragraph says where the comparison stops so that the next reader does not
// have to find the edge by driving it.
const abBoundary = "What that claim covers is this repository's own files: every source file the\n" +
	"suite compiles, and every module and workspace file that decides how those\n" +
	"sources are compiled, which is where a directive that changes the compiled\n" +
	"program without changing a line of Go would be. What it does not cover is the\n" +
	"toolchain and the module cache. Those are not read byte for byte because one\n" +
	"`go` command on one machine built both sides within minutes of each other, so\n" +
	"a dependency that moved between the two sides shows above as a different\n" +
	"version rather than as different bytes.\n\n"

// abNameFiles lists files at a length a pull request comment can carry. See
// [abNamedFiles] for why it stops.
func abNameFiles(b *strings.Builder, paths []string) {
	named := paths
	if len(named) > abNamedFiles {
		named = named[:abNamedFiles]
	}
	for _, path := range named {
		fmt.Fprintf(b, "- `%s`\n", path)
	}
	if rest := len(paths) - len(named); rest > 0 {
		fmt.Fprintf(b, "- and %d more\n", rest)
	}
}

// abCount writes a count the way a sentence wants it rather than the way a
// format verb gives it. One of a thing is "the one" and not "the 1", and a
// report that a reader has to forgive is one they stop reading carefully.
//
// The plural is a format string and the singular is not, because the singular
// has no number to print. So a plural written without a verb in it comes out
// of Sprintf with the count appended as a formatting error, in bold, in the
// first paragraph of a pull request comment. That happened, and it was found
// by reading a rendered report rather than by a test, which is why
// [TestTheReportNeverRendersAFormattingError] now reads every branch of the
// section it happened in.
func abCount(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return fmt.Sprintf(many, n)
}

// abNamedFiles is how many differing files the report names before it starts
// counting them instead. A pull request that rewrote the suite would otherwise
// put its whole file list at the top of a comment, and the point of the list
// is to let a reader recognise what changed rather than to enumerate it.
const abNamedFiles = 8

// abWhatRan says what was run and where, which is what a reader needs before a
// figure means anything at all.
func abWhatRan(b *strings.Builder, r ab) {
	b.WriteString("## What ran\n\n")
	fmt.Fprintf(b, "- **Base**: %s, which is what `%s` named.\n", abRevision(r.Base), r.BaseRef)
	fmt.Fprintf(b, "- **This tree**: %s.\n", abRevision(r.Tree))
	fmt.Fprintf(b, "- **Suite**: `%s`, which runs %d cell(s) at `-benchtime %v -count %d`, under the same flags on both sides.\n",
		r.Suite.Name, r.Projection.Cells, r.Suite.BenchTime, r.Suite.Count)
	fmt.Fprintf(b, "- **Rounds**: %s\n", abRoundNote(r.Rounds))
	fmt.Fprintf(b, "- **Machine**: %s. %s\n", abMachineLine(r.Machine), abMachineStanding(r.Machine))
	fmt.Fprintf(b, "- **Measurement**: %v at the base and %v in this tree, compiling each side included.\n\n",
		r.Base.Elapsed.Round(time.Second), r.Tree.Elapsed.Round(time.Second))
}

// abRevision is an arm's revision as the report prints it.
func abRevision(arm *abArm) string {
	switch {
	case arm == nil || arm.Revision == "":
		return "(no revision recorded)"
	case arm.Dirty:
		return "`" + short(arm.Revision) + "`, with uncommitted changes on top of it"
	default:
		return "`" + short(arm.Revision) + "`"
	}
}

// abMachineLine describes the machine in one line, out of what the profile
// found rather than out of what a runner is assumed to be.
func abMachineLine(p machine.Profile) string {
	parts := []string{p.Name}
	if p.CPU.Model != "" {
		parts = append(parts, p.CPU.Model)
	}
	if p.CPU.VisibleCPUs > 0 {
		parts = append(parts, fmt.Sprintf("%d processor(s) visible", p.CPU.VisibleCPUs))
	}
	parts = append(parts, p.Go.GOOS+"/"+p.Go.GOARCH)
	if p.Kernel != "" {
		parts = append(parts, "kernel "+p.Kernel)
	}
	if p.Go.Version != "" {
		parts = append(parts, p.Go.Version)
	}
	return strings.Join(parts, ", ")
}

// abMachineStanding says what the machine is worth as a place to measure.
//
// The profile's own caveat is quoted where it has one, because that sentence
// is what every other artifact of this repository carries and a second wording
// for the same fact is a second thing to keep true.
func abMachineStanding(p machine.Profile) string {
	if p.Caveat != "" {
		return p.Caveat
	}
	if p.Provisional {
		return "Not a reference machine: its results are usable for relative comparison, not for freezing a default or making a public claim."
	}
	return "This is not one of the reference machines the design names, whatever its profile says, because a machine a pull request happened to land on is not a machine anybody has calibrated."
}

// abWhatItDecides is the section that stops the table below being read as a
// verdict, and it is the reason this job exists in the shape it does.
func abWhatItDecides(b *strings.Builder, r ab) {
	b.WriteString("## What this comparison can and cannot decide\n\n")
	b.WriteString("the design says two things about this, and they pull in\n")
	b.WriteString("opposite directions. Among its principles it lists \"interleaved A/B for PR\n")
	b.WriteString("gating\". Two clauses later it confines hosted CI to \"smoke and relative A/B\n")
	b.WriteString("only\". Quoting the first alone would make this table a gate that nobody\n")
	b.WriteString("enforces; quoting the second alone would make it pointless.\n\n")
	b.WriteString("No source-linked calibration with retained raw outputs is available.\n")
	b.WriteString("Hosted comparisons report relative timings and cannot freeze a default\n")
	b.WriteString("or support a public performance claim. This is not a reference machine.\n")
	b.WriteString("So this job reports and does not block. The `ci` workflow blocks on the gates\n")
	b.WriteString("it runs, which hold the library's designated zero-allocation paths to zero and\n")
	b.WriteString("cover no benchmark cell, and this report calls nothing\n")
	b.WriteString(abNoWords + ".\n\n")
	b.WriteString("What the timed figures below support is a decision about where to look next.\n")
	b.WriteString("Two sets of measurements taken on one machine within minutes of each other are\n")
	b.WriteString("a reason to go and measure on a machine that can decide; they are not that\n")
	b.WriteString("measurement, and a percentage in the last column is not a result.\n\n")
	if r.Suite.Name == abCalibrationSuite {
		b.WriteString("This suite can also be used for machine calibration. It is\n")
		b.WriteString("chosen here for what it costs rather than for what it measures: it benchmarks\n")
		b.WriteString("a native Go map and a `sync.Map`, so it exercises the machine and imports\n")
		b.WriteString("nothing from this repository. That is why the first section above is worth\n")
		b.WriteString("reading before this table, and why it is established from what was extracted\n")
		b.WriteString("rather than asserted here: on most pull requests the two sides are the same\n")
		b.WriteString("program, and on the ones where they are not, this paragraph would be wrong.\n\n")
	}
}

// abCountedSection writes the differences that need no threshold, and it comes
// before the timed ones because it is the part of this report that is decided
// rather than recorded.
//
// The wording is firmer than the timed section's on purpose. An allocation is a
// discrete event: there is nothing for the machine's noise to do to a count of
// them, no calibration to consult and no interval to overlap, so a cell that
// allocated nothing and now allocates something has changed and this report
// says so in the indicative.
//
// What it still does not do is fail. Three reasons, and the third is the one
// that decided it:
//
//   - This job's exit status is its own health. It is non-zero when the runner
//     could not do its job and at no other time, because a check that goes red
//     both for a broken archive and for a finding teaches its readers that red
//     means the archive broke again, and then the finding goes past them too.
//   - Where the `ci` workflow does block on allocations, two failing checks
//     over one fact do not enforce it twice. They cost a second investigation
//     and a second dismissal, and the one that a reader learns to dismiss is
//     the one on the noisy machine.
//   - Where it does not, a failure here would be a new gate on a hosted
//     runner, which is the thing the benchmark policy and this job's own comment rule out.
//     The honest thing this machine can offer for such a cell is a statement,
//     made plainly and left in front of a human, and that is what this section
//     is.
//
// The second of those is not the common case, and the rendered section says so
// rather than implying the comfortable one. What `make gates` runs is the
// allocation, inlining, bounds-check and layout tests of each module: they hold
// the library's designated zero-allocation paths to zero and they run no
// benchmark cell at all. So for this suite, and for every other suite this
// command can be pointed at, nothing downstream catches what this section
// reports.
func abCountedSection(b *strings.Builder, r ab, c comparison) {
	b.WriteString("## Counted differences\n\n")
	b.WriteString("Allocations and bytes per operation, wherever either differs between the two\n")
	b.WriteString("sides. These are the figures this machine's noise cannot touch: an allocation\n")
	b.WriteString("is a discrete event rather than a measurement, so there is no threshold to\n")
	b.WriteString("pass and no calibration to consult, and a difference here is a difference.\n\n")

	rows := countedFigures(c)
	if len(rows) == 0 {
		b.WriteString("Neither side allocates anything the other does not. This is the part of the\n")
		b.WriteString("comparison that is decided rather than recorded, and it is decided.\n\n")
		return
	}
	b.WriteString("| Cell | Metric | Base | This tree | Change |\n|---|---|---|---|---|\n")
	for _, f := range rows {
		fmt.Fprintf(b, "| `%s` | %s | %s | %s | %s |\n", f.ID, countedMetrics[f.Unit], trim(f.Base), trim(f.Now), f.ChangeText())
	}
	b.WriteString("\nThis is a change in what the code does and not in what the machine did, and\n")
	b.WriteString("nothing blocks on it. What `make gates` runs, which is what the `ci` workflow's\n")
	b.WriteString("gate job runs, is the allocation, inlining, bounds-check and layout tests of\n")
	b.WriteString("each module, together with the escape-analysis and exported-API checks. Those\n")
	b.WriteString("hold the library's designated zero-allocation paths to zero. They run no\n")
	b.WriteString("benchmark cell, so no cell in the table above is among them, and this report is\n")
	b.WriteString("where the difference is stated rather than a second copy of somewhere it is\n")
	b.WriteString("caught.\n\n")
	b.WriteString("It is still not failed on here. This job's exit status is its own health: a\n")
	b.WriteString("check that went red for a finding as well as for a broken archive would teach\n")
	b.WriteString("its readers that red means the archive broke again, and the next finding would\n")
	b.WriteString("go past them with it. A statement made plainly and left in front of a person is\n")
	b.WriteString("what this machine can honestly offer for a cell nothing else covers.\n\n")
	if r.Suite.Name == abCalibrationSuite {
		b.WriteString("For this suite in particular a counted difference cannot have come from the\n")
		b.WriteString("library at all, because the sentinel package imports nothing from this\n")
		b.WriteString("repository.\n")
		switch {
		case r.Source.Established && r.Source.Differs:
			b.WriteString("The first section above says the two sides compiled different programs, so\n")
			b.WriteString("this is the calibration workload itself having moved, and the benchmark policy's\n")
			b.WriteString("thresholds were derived from the workload as it was.\n\n")
		case r.Source.Established:
			b.WriteString("The first section above says the two sides compiled the same program, so this\n")
			b.WriteString("did not come from anything in this repository. What is left is the toolchain\n")
			b.WriteString("or the machine, which is a stranger thing than a changed workload and worth\n")
			b.WriteString("somebody looking at.\n\n")
		default:
			b.WriteString("It means the calibration workload itself has moved, or the toolchain did, and\n")
			b.WriteString("the benchmark policy's thresholds were derived from the workload as it was.\n\n")
		}
	}
}

// abTimedSection writes every timed figure both sides measured.
//
// Every cell is listed and no row is marked. There is deliberately no column
// saying whether a difference is real, not even the overlap of the two
// intervals, which would be cheap to compute and is the single most misleading
// thing this report could carry: an interval on this machine is whatever the
// runner's noise was over a few seconds, the benchmark policy found intervals from a
// quieter machine wide enough to admit a large slowdown, and a column that
// appeared to decide would be read as the verdict this job may not give.
func abTimedSection(b *strings.Builder, c comparison) {
	b.WriteString("## Timed figures\n\n")
	b.WriteString("Every cell both sides measured. Each figure is the median of that side's\n")
	b.WriteString("samples over all its rounds, followed by the half-width of the 95 per cent\n")
	b.WriteString("confidence interval of the mean. The last column is the change as a percentage\n")
	b.WriteString("of the base, positive where the figure rose.\n\n")
	rows := timedFigures(c)
	if len(rows) == 0 {
		b.WriteString("Neither side reported a timed figure, which means the runs produced rows this\n")
		b.WriteString("report cannot read and is worth someone looking at the raw output for.\n\n")
		return
	}
	b.WriteString("| Cell | Metric | Base | This tree | Change |\n|---|---|---|---|---|\n")
	for _, f := range rows {
		fmt.Fprintf(b, "| `%s` | %s | %s | %s | %s |\n", f.ID, f.Unit,
			figure(f.Base, f.BaseCI), figure(f.Now, f.NowCI), f.ChangeText())
	}
	b.WriteString("\nThe table is the whole of the suite and not a selection, and no row is marked\n")
	b.WriteString("as worth your attention, because marking one would be this machine deciding\n")
	b.WriteString("something it cannot decide. There is no column for whether a difference is\n")
	b.WriteString("real, and the intervals beside the medians are not one either: they say how\n")
	b.WriteString("much this machine's figures moved over a few seconds and not what a change\n")
	b.WriteString("would have to be to show through that.\n\n")
}

// abMethod says how the two sides were run and what the method does not fix,
// because a reader who does not know the arms were interleaved has no way to
// judge how much the table is worth.
func abMethod(b *strings.Builder, r ab) {
	b.WriteString("## How it was run\n\n")
	fmt.Fprintf(b, "The base was materialised out of the repository with `git archive`, which leaves\n")
	b.WriteString("the working tree, the index and the list of worktrees untouched, and both sides\n")
	b.WriteString("were built by the one toolchain on the one machine. What the rounds then did\n")
	b.WriteString("was this, in order:\n\n")
	fmt.Fprintf(b, "> %s\n\n", abSequence(r.Rounds))
	b.WriteString(abWhyTheOrder(r.Rounds) + "\n\n")
	b.WriteString("That is the second best thing and not the right one. the benchmark policy concluded that a\n")
	b.WriteString("figure from one run cannot be compared with a figure from another on these\n")
	b.WriteString("machines, which is why the driver bake-off puts every arm inside one process.\n")
	b.WriteString("Two commits cannot go in one process, because the two sides are two programs\n")
	b.WriteString("built from two trees. Alternating rounds is what is left, and it leaves this:\n\n")
	b.WriteString("- The sides are still two processes, so whatever belongs to a process rather\n")
	b.WriteString("  than to the code is charged to whichever side ran in it.\n")
	b.WriteString("- It does not make the machine quiet. The spread around each figure is the\n")
	b.WriteString("  runner's noise, and that is what makes the timed table a question.\n")
	b.WriteString("- It cancels drift and not a step. A machine that changes state once, halfway\n")
	b.WriteString("  through the job, gives that change wholly to whichever side was running.\n\n")
	b.WriteString("Written by `iqkvs-bench ab`, and not by `golang.org/x/perf/cmd/benchstat`, which\n")
	b.WriteString("this module does not require. The medians and the intervals are the ones the\n")
	b.WriteString("same parser writes into every artifact's `summary.json`.\n")
}

// renderABFailure writes the report for a comparison that never happened.
//
// It exists because the job posts this file as a comment whatever the outcome,
// and an author whose pull request produced no figures has to be able to tell
// what happened. Which of the two it was is the first sentence, because the
// two send a reader to different places and the wrong one wastes their day.
//
// The four things this command fails for are not one kind of thing. Three of
// them are its own machinery, which an author of a pull request can do nothing
// about. The fourth, a suite run that did not finish, is on the arm built from
// the pull request's own tree most often the branch itself: code that does not
// compile, or a benchmark that panicked. Telling that author to go and look at
// the runner is telling them to look at the one place the fault is not.
func renderABFailure(r ab, f abFault, err error) []byte {
	var b strings.Builder
	b.WriteString(abCommentMarker + "\n")
	switch r.Suite.Name {
	case "":
		// Before the suite was settled there is no suite to name, and "the
		// (no suite) suite" is a heading that makes a reader distrust the rest
		// of the page before they have read any of it.
		b.WriteString("# The base against this tree\n\n")
	default:
		fmt.Fprintf(&b, "# The %s suite, the base against this tree\n\n", r.Suite.Name)
	}
	switch {
	case f == faultChange:
		b.WriteString("**This comparison did not run, so there are no figures below, and what failed\n")
		b.WriteString("is this branch rather than the runner.** The suite was built and run from this\n")
		b.WriteString("tree and it did not finish. On a pull request that is most often the branch's\n")
		b.WriteString("own code: something under test does not compile, or a benchmark panicked.\n")
		if r.Base != nil && r.Base.Runs > 0 {
			fmt.Fprintf(&b, "The same suite at the base commit ran %d time(s) on this machine within minutes\nof it, so the machine was able to run it.\n", r.Base.Runs)
		}
		b.WriteString("The tail of the failed run is in this job's log, and it is the thing to read\nfirst.\n\n")

	case f == faultCells:
		b.WriteString("**This comparison did not run, so there are no figures below, and what stopped\n")
		b.WriteString("it is this change rather than the runner.** Nothing failed. Both sides were\n")
		b.WriteString("built, both sides ran every round they were asked for, and there is no broken\n")
		b.WriteString("build and no tail of a failed run in this job's log to go and read.\n")
		b.WriteString("What stopped it is that the two sides did not measure the same set of cells.\n")
		b.WriteString("The source line below says the two sides compiled different programs, so this\n")
		b.WriteString("change added a benchmark or took one away, and the two sides therefore no\n")
		b.WriteString("longer measure the same cells.\n")
		b.WriteString("That is an ordinary thing for a change to a suite to do and it is not a fault\n")
		b.WriteString("in the branch. It leaves nothing to compare: a cell only one side runs has no\n")
		b.WriteString("figure to be put beside, and a table of whatever the two happened to share\n")
		b.WriteString("would be a report on the part nobody altered. Which cells moved is below, and\n")
		b.WriteString("a figure for a cell this job cannot pair has to come from a machine that can\n")
		b.WriteString("decide rather than from here.\n\n")

	case r.Base == nil:
		// Nothing was prepared, so the four failures below are not what
		// happened and listing them would send a reader looking for an
		// archive that was never taken.
		b.WriteString("**This comparison did not run, so there are no figures below, and what failed\n")
		b.WriteString("is the runner rather than the change.** It stopped on the way in, before\n")
		b.WriteString("either side had been prepared, so nothing was built from your tree and\n")
		b.WriteString("nothing was measured. What it was asked for, or what it needed and did not\n")
		b.WriteString("find, is below.\n\n")

	default:
		b.WriteString("**This comparison did not run, so there are no figures below, and what failed\n")
		b.WriteString("is the runner rather than the change.** This job reports timings and never\n")
		b.WriteString("blocks on them, so the only things it fails for are a base it cannot resolve,\n")
		b.WriteString("an archive it cannot take, a suite run that does not finish, and two sides\n")
		b.WriteString("that did not measure the same cells. Two of those four can be the change's\n")
		b.WriteString("own: the run of the suite built from your tree, and a set of cells that moved\n")
		b.WriteString("because the change added a benchmark or took one away. This was neither of\n")
		b.WriteString("them.\n\n")
	}
	fmt.Fprintf(&b, "> %s\n\n", err)
	b.WriteString("## What had been decided when it stopped\n\n")
	fmt.Fprintf(&b, "- **Base**: `%s`.\n", orNone(r.BaseRef))
	fmt.Fprintf(&b, "- **Suite**: `%s`.\n", abSuiteName(r))
	fmt.Fprintf(&b, "- **Rounds**: %d of each side were asked for. %s\n", r.Rounds, abRunsSoFar(r))
	fmt.Fprintf(&b, "- **Machine**: %s.\n", abMachineLine(r.Machine))
	fmt.Fprintf(&b, "- **Source**: %s.\n\n", abSourceLine(r.Source))
	b.WriteString("Nothing about the timings of this change has been established either way, and\n")
	b.WriteString("nothing here is a gate. The gates the `ci` workflow runs are unaffected by this\n")
	b.WriteString("job and block on their own.\n")
	return []byte(b.String())
}

// abRunsSoFar says how much had actually been measured when it stopped, which
// is what tells a reader whether the failure was at the start or most of the
// way through.
//
// A run that did not finish is not counted here, so the side that broke is the
// side whose count is short, and the sentence says that rather than leaving a
// reader to infer it. It used to say the opposite: the count was taken before
// the run's error was looked at, so a report whose prose said the tree's suite
// had not finished carried a bullet a few lines below it saying the tree had
// run, and the one bullet a reader consults for how far it got was the one
// thing in the report that was false.
func abRunsSoFar(r ab) string {
	if r.Base == nil || r.Tree == nil {
		return "Neither side ran."
	}
	return fmt.Sprintf("The base finished %d run(s) and this tree finished %d run(s) before it stopped, "+
		"and a run that did not finish is not counted among them.", r.Base.Runs, r.Tree.Runs)
}

// abSuiteName is the suite's name, or a stand-in for a failure that happened
// before there was one.
func abSuiteName(r ab) string {
	if r.Suite.Name == "" {
		return "(no suite)"
	}
	return r.Suite.Name
}
