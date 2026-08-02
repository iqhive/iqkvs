// Command benchgate refuses a release that has no benchmark behind it.
//
// The project's central promise is that its performance claims are measured.
// That promise is worth nothing if a release can be cut without running the
// measurements, so the gate is mechanical: no artifact, no release.
//
// It checks that the release suite produced a summary and an environment
// manifest for the required machines, which since the benchmark policy's amendment is
// refbox-amd64 alone, that they describe the commit being
// released rather than some earlier state, and that the machines are ones whose
// results may be quoted. A machine marked provisional (virtualised, sharing a
// host, or with an unpinned frequency governor) is refused unless the release
// explicitly opts in, which is permitted only for a tag gate.PreV1 accepts: a
// v0 tag, or any pre-release tag, which is one whose version has a hyphen, such
// as vX.Y.Z-rc.N or vX.Y.Z-beta.N, whatever its major version.
//
// There are two ways to opt in. -allow-provisional opts in outright and is
// refused for any tag gate.PreV1 does not accept, which is a v1 or later
// release. -provisional-before-v1 opts in exactly when gate.PreV1 accepts the
// tag, and the release workflow passes it for every tag, so that whether a tag
// may quote a provisional machine is decided by the same function the release
// notes and tagcheck call rather than by a second copy of the rule in the
// workflow.
//
// The rule itself lives in dev/release/internal/gate, because the release notes
// have to report what this command made of a release and a second reading of
// the same tree can disagree with this one.
//
// Usage:
//
//	go run ./dev/release/cmd/benchgate -tag v0.2.0 -commit "$(git rev-parse HEAD)" -provisional-before-v1
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/iqhive/iqkvs/dev/release/internal/gate"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// options is what one run of the command was asked for.
type options struct {
	tag    string
	commit string
	root   string
	// allowProvisional opts in to a provisional machine outright.
	allowProvisional bool
	// provisionalBeforeV1 opts in when gate.PreV1 accepts the tag.
	provisionalBeforeV1 bool
}

// errNoTag is the one argument error the flag package does not report itself.
var errNoTag = errors.New("-tag is required")

// parse reads the command's arguments.
//
// It is a function of its own so that a test can hand it the arguments the
// release workflow passes and ask what this command would make of them, which
// is the only way to hold the workflow and the Go rule to one answer.
func parse(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("benchgate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.tag, "tag", "", "tag being released, for example v0.2.0 (required)")
	fs.StringVar(&o.commit, "commit", "", "commit being released")
	fs.StringVar(&o.root, "root", ".", "repository root")
	fs.BoolVar(&o.allowProvisional, "allow-provisional", false,
		"accept results from a machine marked provisional; permitted only for a v0 or pre-release tag")
	fs.BoolVar(&o.provisionalBeforeV1, "provisional-before-v1", false,
		"accept results from a machine marked provisional when gate.PreV1 accepts the tag, which is a v0 "+
			"or pre-release tag, and not otherwise; the release workflow passes this for every tag")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if o.tag == "" {
		return o, errNoTag
	}
	return o, nil
}

// acceptsProvisional reports whether this run opts in to a provisional
// machine.
func (o options) acceptsProvisional() bool {
	return o.allowProvisional || (o.provisionalBeforeV1 && gate.PreV1(o.tag))
}

// run is the command, returning its exit status.
func run(args []string, stdout, stderr io.Writer) int {
	o, err := parse(args, stderr)
	switch {
	case errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errNoTag):
		fmt.Fprintln(stderr, "benchgate: "+err.Error())
		return 2
	case err != nil:
		// The flag package has already said what was wrong and printed the
		// usage.
		return 2
	}

	problems := gate.Refusals(o.root, o.tag, o.commit, o.acceptsProvisional())
	if len(problems) == 0 {
		fmt.Fprintf(stdout, "benchgate: %s has the benchmark artifacts it needs\n", o.tag)
		return 0
	}
	for _, p := range problems {
		fmt.Fprintln(stderr, "  "+p)
	}
	fmt.Fprint(stderr, advice(o.tag))
	return 1
}

// advice is what a person does about a refusal. It names the workflow and the
// directory rather than leaving the reader to find them, because the refusal is
// most often read by somebody who has just discovered the release cannot be
// cut.
func advice(tag string) string {
	var runs strings.Builder
	for _, m := range gate.RequiredMachines() {
		fmt.Fprintf(&runs, "    gh workflow run bench-release -f version=%s -f machine=%s\n", tag, m)
	}
	return fmt.Sprintf(`
benchgate: %s cannot be released.

No benchmark run, no release. Run the release suite on each required machine:

%s
and commit the artifacts under dev/bench/results/%s/.
`, tag, runs.String(), tag)
}
