package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/drivers/standard"
	"github.com/iqhive/iqkvs/dsn"
)

// dsnEnv is where the connection string comes from by default.
const dsnEnv = "IQKVS_DSN"

// connectionString returns the string to open, from the place the options name.
//
// The order is deliberate and the reason is the help's: the environment and a
// file leave nothing in the shell history or the process table, and the command
// line leaves both. A caller who wants the third has to say so in a flag whose
// name is what it costs.
func connectionString(o options) (string, error) {
	switch {
	case o.dsn != "" && !o.dsnOnCommandLine:
		return "", misusedf("-dsn puts the connection string in the shell history and in the process " +
			"table for every user on this machine; set " + dsnEnv + ", or -dsn-file, or pass " +
			"-dsn-on-command-line to say you have read this")
	case o.dsn != "":
		return o.dsn, nil
	case o.dsnFile != "":
		raw, err := os.ReadFile(o.dsnFile)
		if err != nil {
			// The path is named and the contents are not, because a file that
			// could not be read may still have been the right file.
			return "", fmt.Errorf("reading the connection string from %s: %w", o.dsnFile, err)
		}
		return strings.TrimSpace(string(raw)), nil
	}
	if raw := strings.TrimSpace(os.Getenv(dsnEnv)); raw != "" {
		return raw, nil
	}
	return "", misusedf("no connection string: set %s, or pass -dsn-file, or pass -dsn with "+
		"-dsn-on-command-line", dsnEnv)
}

// open builds the store a verb that only reads acts on. A verb that changes
// the store uses [openForWrite], which applies the locality rule first.
func open(ctx context.Context, o options) (iqkvs.Store, error) {
	raw, err := connectionString(o)
	if err != nil {
		return nil, err
	}
	// Parsed before it is opened, so that whatever the parser says, it says
	// with the credential removed: every error dsn produces carries URL.Raw,
	// which is the redacted form.
	if _, err := dsn.Parse(raw); err != nil {
		return nil, err
	}
	return standard.Open(ctx, raw)
}

// openForWrite is [open] for a verb that changes the store, with the locality
// rule applied before anything is dialled.
//
// Before, and not after: a tool that opened first would contact somebody else's
// server to find out it was not going to write to it, and would never reach the
// refusal at all when that server is unreachable, so the rule would hold only
// for the addresses that answered.
func openForWrite(ctx context.Context, o options, what string) (iqkvs.Store, error) {
	raw, err := connectionString(o)
	if err != nil {
		return nil, err
	}
	u, err := dsn.Parse(raw)
	if err != nil {
		return nil, err
	}
	if err := requireLocal(o, isLocal(u), what); err != nil {
		return nil, err
	}
	return standard.Open(ctx, raw)
}

// inProcess names the schemes whose host position is not a network address.
//
// It has to be a table rather than a rule read off the string, because the host
// position means different things: memory:// puts a selector there, file://
// puts the first segment of a relative path, and a tool that read either as a
// hostname would refuse to write to an in-process map. A grammar cannot say
// either, because it names the configuration field the position binds to and
// not what the field means.
//
// An unknown scheme is not here, so it is treated as remote. That is the
// direction to fail in, and TestEverySchemeTheBundleClaimsIsClassified makes a
// driver joining the bundle a decision here rather than a default.
func inProcess() map[string]bool {
	return map[string]bool{
		"memory": true,
		"null":   true,
		"file":   true,
	}
}

// isLocal reports whether a connection string names a store on this machine.
//
// Two ways to be. A scheme whose calls do not leave the process is local by
// construction. A scheme whose calls do is local when every address it was
// given is a loopback one — every one of them rather than any, because a string
// naming a loopback address and a colleague's server is a string that reaches
// the colleague's server.
func isLocal(u dsn.URL) bool {
	if inProcess()[strings.ToLower(u.Scheme)] {
		return true
	}
	if len(u.Hosts) == 0 {
		return true
	}
	for _, host := range u.Hosts {
		if !hostIsLocal(host) {
			return false
		}
	}
	return true
}

// hostIsLocal reports whether one address is on this machine.
//
// It resolves nothing. A name that resolves to a loopback address today may
// resolve elsewhere tomorrow, and a tool that decided a safety question by
// asking a resolver would be deciding it with somebody else's answer. What
// counts is what was written: a loopback literal, or one of the two names the
// operating system reserves for one.
func hostIsLocal(host string) bool {
	name := host
	if h, _, err := net.SplitHostPort(host); err == nil {
		name = h
	}
	name = strings.Trim(name, "[]")
	switch strings.ToLower(name) {
	case "", "localhost", "localhost.localdomain", "ip6-localhost", "ip6-loopback":
		return true
	}
	if ip := net.ParseIP(name); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// requireLocal refuses a write against an address that is not on this machine.
func requireLocal(o options, local bool, what string) error {
	if local || o.allowNonLocal {
		return nil
	}
	return misusedf("%s would change a store at an address that is not on this machine; "+
		"pass -allow-nonlocal if that is what you meant", what)
}
