package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
)

// exit codes, so that a script can tell the three apart.
const (
	exitOK      = 0
	exitFailed  = 1
	exitMisused = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// options are everything the flags set, gathered so that the verbs take one
// value and the tests can build one without a command line.
type options struct {
	dsn              string
	dsnFile          string
	dsnOnCommandLine bool
	allowNonLocal    bool
	limit            int
	prefix           string
	values           bool
	ttl              string
}

// run is main with its input and output passed in, so that every path through
// this program is reachable from a test with stdout and stderr captured.
//
// That is not a convenience. What the tests decide is that no connection string
// reaches either stream under any verb and any failure path, and a program whose
// output went straight to the process's own descriptors could not be asked.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	var o options
	fs := flag.NewFlagSet("iqkvsctl", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.dsn, "dsn", "", "connection string; needs -dsn-on-command-line, and see why in the help")
	fs.StringVar(&o.dsnFile, "dsn-file", "", "file holding the connection string")
	fs.BoolVar(&o.dsnOnCommandLine, "dsn-on-command-line", false,
		"acknowledge that -dsn puts the connection string in the shell history and the process table")
	fs.BoolVar(&o.allowNonLocal, "allow-nonlocal", false,
		"allow a write or a delete against an address that is not on this machine")
	fs.IntVar(&o.limit, "limit", 100, "maximum entries an enumeration yields")
	fs.StringVar(&o.prefix, "prefix", "", "restrict an enumeration to keys beginning with this")
	fs.BoolVar(&o.values, "values", false, "print values as well as keys when enumerating")
	fs.StringVar(&o.ttl, "ttl", "", "expiry for a write, as a duration such as 30s")
	fs.Usage = func() { usage(stderr, fs) }

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitMisused
	}

	rest := fs.Args()
	if len(rest) == 0 {
		usage(stderr, fs)
		return exitMisused
	}

	verb, ok := verbs()[rest[0]]
	if !ok {
		fmt.Fprintf(stderr, "iqkvsctl: %q is not a verb; the verbs are %s\n",
			rest[0], strings.Join(verbNames(), ", "))
		return exitMisused
	}

	if err := verb.run(ctx, o, rest[1:], stdout); err != nil {
		if errors.Is(err, errMisused) {
			fmt.Fprintf(stderr, "iqkvsctl %s: %v\nusage: iqkvsctl %s %s\n", verb.name, err, verb.name, verb.args)
			return exitMisused
		}
		fmt.Fprintf(stderr, "iqkvsctl %s: %v\n", verb.name, err)
		return exitFailed
	}
	return exitOK
}

// errMisused marks a failure that is the caller's command rather than the
// store's answer, so that a script can tell a typo from an outage.
var errMisused = errors.New("misused")

// misusedf builds one.
func misusedf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errMisused, fmt.Sprintf(format, args...))
}

// usage prints the help, which says what the tool will not do as well as what
// it will.
func usage(w io.Writer, fs *flag.FlagSet) {
	fmt.Fprint(w, `iqkvsctl reads and writes an iqkvs store.

usage: iqkvsctl [flags] <verb> [arguments]

verbs:
`)
	for _, name := range verbNames() {
		v := verbs()[name]
		fmt.Fprintf(w, "  %-12s %-28s %s\n", v.name, v.args, v.summary)
	}
	fmt.Fprint(w, `
The connection string comes from IQKVS_DSN, or from the file named by
-dsn-file. It is not taken from the command line unless
-dsn-on-command-line is given as well, because a string on a command line is
in the shell history and in the process table for every user on this machine
for as long as this process runs, and no amount of redaction inside the
process changes that.

This tool never empties a store: there is no clear, no flush and no drop,
whatever flags might guard one. It provisions nothing, it does not expose a
driver's native client, and it refuses a write or a delete against an address
that is not on this machine unless -allow-nonlocal is given.

flags:
`)
	fs.PrintDefaults()
}
