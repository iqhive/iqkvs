package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// verb is one subcommand.
type verb struct {
	name    string
	args    string
	summary string
	run     func(ctx context.Context, o options, args []string, out io.Writer) error
}

// verbs is the API contract's list and nothing else.
//
// The list is a function rather than a package-level map because this
// repository has no package-level mutable state, and a test asserts over what
// it returns: a verb added here that the design does not name, or one it
// names that is missing, is a failure rather than a surprise. There is no
// conformance verb; see the package documentation for why that question is
// settled rather than pending.
func verbs() map[string]verb {
	return map[string]verb{
		"get":      {name: "get", args: "<key>", summary: "print the value under a key", run: runGet},
		"set":      {name: "set", args: "<key> <value>", summary: "write a value, optionally with -ttl", run: runSet},
		"delete":   {name: "delete", args: "<key>", summary: "remove a key", run: runDelete},
		"exists":   {name: "exists", args: "<key>", summary: "report whether a key is present", run: runExists},
		"scan":     {name: "scan", args: "[-prefix p] [-limit n]", summary: "enumerate keys, bounded", run: runScan},
		"ping":     {name: "ping", args: "", summary: "report whether the store answers", run: runPing},
		"describe": {name: "describe", args: "", summary: "print the store's whole descriptor", run: runDescribe},
		"bench-smoke": {
			name: "bench-smoke", args: "[-limit n]",
			summary: "time a short read and write loop against the store",
			run:     runBenchSmoke,
		},
	}
}

// verbNames is the verbs in the order the help prints them.
func verbNames() []string {
	out := make([]string, 0, len(verbs()))
	for name := range verbs() {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// runGet prints the value under a key.
//
// A miss is not an error and does not print an empty line: it prints nothing and
// exits zero, because a miss is an ordinary outcome and a script that told the
// two apart by the exit code would be wrong about every cold cache.
func runGet(ctx context.Context, o options, args []string, out io.Writer) error {
	if len(args) != 1 {
		return misusedf("one key")
	}
	store, err := open(ctx, o)
	if err != nil {
		return err
	}
	defer closeStore(store, &err)

	value, found, err := store.Get(ctx, args[0])
	if err != nil {
		return err
	}
	if !found {
		fmt.Fprintln(out, "(miss)")
		return nil
	}
	_, err = out.Write(append(value, '\n'))
	return err
}

// runSet writes a value.
func runSet(ctx context.Context, o options, args []string, out io.Writer) error {
	if len(args) != 2 {
		return misusedf("one key and one value")
	}
	store, err := openForWrite(ctx, o, "set")
	if err != nil {
		return err
	}
	defer closeStore(store, &err)

	key, value := args[0], []byte(args[1])
	if o.ttl == "" {
		if err := store.Set(ctx, key, value); err != nil {
			return err
		}
		fmt.Fprintln(out, "ok")
		return nil
	}

	ttl, perr := time.ParseDuration(o.ttl)
	if perr != nil {
		return misusedf("-ttl %q is not a duration", o.ttl)
	}
	w, ok := iqkvs.FeaturesOf(store).TTLWriter()
	if !ok {
		return errors.New("this store does not write with an expiry")
	}
	if err := w.SetTTL(ctx, key, value, ttl); err != nil {
		return err
	}
	fmt.Fprintln(out, "ok")
	return nil
}

// runDelete removes a key.
func runDelete(ctx context.Context, o options, args []string, out io.Writer) error {
	if len(args) != 1 {
		return misusedf("one key")
	}
	store, err := openForWrite(ctx, o, "delete")
	if err != nil {
		return err
	}
	defer closeStore(store, &err)
	if err := store.Delete(ctx, args[0]); err != nil {
		return err
	}
	fmt.Fprintln(out, "ok")
	return nil
}

// runExists reports whether a key is present.
func runExists(ctx context.Context, o options, args []string, out io.Writer) error {
	if len(args) != 1 {
		return misusedf("one key")
	}
	store, err := open(ctx, o)
	if err != nil {
		return err
	}
	defer closeStore(store, &err)

	e, ok := iqkvs.FeaturesOf(store).Exister()
	if !ok {
		return errors.New("this store has no existence check")
	}
	found, err := e.Exists(ctx, args[0])
	if err != nil {
		return err
	}
	fmt.Fprintln(out, found)
	return nil
}

// runScan enumerates keys, bounded.
//
// Bounded by default and bounded by this tool rather than by the store: the
// portable contract already refuses an unbounded scan unless a caller says so
// explicitly, and an operator who typed a verb into a terminal did not.
func runScan(ctx context.Context, o options, args []string, out io.Writer) error {
	if len(args) != 0 {
		return misusedf("no arguments; use -prefix and -limit")
	}
	if o.limit <= 0 {
		return misusedf("-limit must be positive")
	}
	store, err := open(ctx, o)
	if err != nil {
		return err
	}
	defer closeStore(store, &err)

	sc, ok := iqkvs.ScannerOf(iqkvs.FeaturesOf(store))
	if !ok {
		return errors.New("this store does not enumerate")
	}
	opts := iqkvs.ScanOptions{Prefix: o.prefix, Limit: o.limit, Values: o.values}
	for entry, serr := range sc.Scan(ctx, opts) {
		if serr != nil {
			return serr
		}
		if o.values {
			fmt.Fprintf(out, "%s\t%s\n", entry.Key, entry.Value)
			continue
		}
		fmt.Fprintln(out, entry.Key)
	}
	return nil
}

// runPing reports whether the store answers.
func runPing(ctx context.Context, o options, args []string, out io.Writer) error {
	if len(args) != 0 {
		return misusedf("no arguments")
	}
	store, err := open(ctx, o)
	if err != nil {
		return err
	}
	defer closeStore(store, &err)

	p, ok := iqkvs.FeaturesOf(store).Pinger()
	if !ok {
		// A store with no ping is one whose calls do not leave the process,
		// and it is answering by existing.
		fmt.Fprintln(out, "ok (this store has no ping: its calls do not leave the process)")
		return nil
	}
	if err := p.Ping(ctx); err != nil {
		return err
	}
	fmt.Fprintln(out, "ok")
	return nil
}

// runDescribe prints the whole descriptor.
//
// It is the reason this tool exists. The rendering is the one the capability
// matrix is generated from, reached through kvtest rather than copied, so the
// two cannot drift: what an operator reads here and what the matrix publishes
// are the same shape of answer about different deployments.
func runDescribe(ctx context.Context, o options, args []string, out io.Writer) error {
	if len(args) != 0 {
		return misusedf("no arguments")
	}
	store, err := open(ctx, o)
	if err != nil {
		return err
	}
	defer closeStore(store, &err)

	rendered, err := kvtest.DescriptorJSON(iqkvs.Inspect(store))
	if err != nil {
		return err
	}
	_, err = out.Write(rendered)
	return err
}

// runBenchSmoke times a short read and write loop.
//
// It is not the make target of the same name, which runs Go benchmarks over
// every module, and the help says so. What this does is what an operator wants
// from a terminal: a few hundred round trips against the deployment in front of
// them, so that "is it slow" has a number beside it.
//
// It writes, so it is held to the same locality rule as set and delete.
func runBenchSmoke(ctx context.Context, o options, args []string, out io.Writer) error {
	if len(args) != 0 {
		return misusedf("no arguments; use -limit for the number of operations")
	}
	if o.limit <= 0 {
		return misusedf("-limit must be positive")
	}
	store, err := openForWrite(ctx, o, "bench-smoke")
	if err != nil {
		return err
	}
	defer closeStore(store, &err)

	const prefix = "iqkvsctl-bench-smoke-"
	value := []byte("iqkvsctl")

	started := time.Now()
	for i := range o.limit {
		key := prefix + strconv.Itoa(i)
		if err := store.Set(ctx, key, value); err != nil {
			return err
		}
		if _, _, err := store.Get(ctx, key); err != nil {
			return err
		}
	}
	elapsed := time.Since(started)

	// Cleaned up, because a tool that left several hundred keys behind in a
	// production store would be doing something an operator did not ask for.
	for i := range o.limit {
		if err := store.Delete(ctx, prefix+strconv.Itoa(i)); err != nil {
			return err
		}
	}

	fmt.Fprintf(out, "%d writes and %d reads in %v, %v per pair\n",
		o.limit, o.limit, elapsed.Round(time.Microsecond), (elapsed / time.Duration(o.limit)).Round(time.Nanosecond))
	return nil
}

// closeStore releases the store and reports a failure to close where the verb
// had none of its own.
//
// dsn.Open returns an iqkvs.Store rather than an iqkvs.ManagedStore, so this is
// iqkvs.Close rather than a method: a tool that skipped it would leak the pool
// and the driver's goroutines, which costs nothing on a single get and matters
// on a long scan.
func closeStore(store iqkvs.Store, err *error) {
	cerr := iqkvs.Close(store)
	if cerr != nil && *err == nil {
		*err = cerr
	}
}
