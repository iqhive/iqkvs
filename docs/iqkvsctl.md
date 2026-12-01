# The operator tool

`cmd/iqkvsctl` reads and writes a store from a terminal.

```
iqkvsctl [flags] <verb> [arguments]
```

| Verb | |
|---|---|
| `get <key>` | print the value under a key |
| `set <key> <value>` | write a value, optionally with `-ttl` |
| `delete <key>` | remove a key |
| `exists <key>` | report whether a key is present |
| `scan [-prefix p] [-limit n]` | enumerate keys, bounded |
| `ping` | report whether the store answers |
| `describe` | print the store's whole descriptor |
| `bench-smoke [-limit n]` | time a short read and write loop |

It is a consumer of [the standard bundle](bundle.md), so every scheme the bundle
claims works here and nothing else does. It takes no third-party dependency of
its own: a tool that adds a flag library or a table renderer has taken a
dependency to save itself work that its users pay for in a binary they operate.

## The connection string does not come from the command line

```sh
export IQKVS_DSN='rediss://user:pass@cache:6379/0'
iqkvsctl get session:1
```

or `-dsn-file /etc/app/kv.dsn`.

A string on a command line is in the shell history, and in the process table for
every user on the machine for as long as the process runs, and in whatever `ps`
output a monitoring agent collects. Go cannot portably rewrite its own argv, so
by the time the tool's first line runs the password has already left. Redaction
is about text once it is inside the process and does not touch that.

`-dsn` accepts one anyway and requires `-dsn-on-command-line` beside it, which
is the acknowledgement that the paragraph above applies.

Everything the tool prints goes through the redacted forms. That no verb and no
failure path prints a credential is asserted over the whole process's output,
which extends to a program the discipline each driver's configuration is held to
over one value.

## `describe` is the reason it exists

```sh
$ iqkvsctl describe
{
  "driver": "redis",
  "implementation": "rueidis",
  "profile": "durable-kv",
  "probed": true,
  "capabilities": {
    "ttl": "native",
    "counter": "native",
    ...
  },
  ...
}
```

The whole descriptor: the profile, the guarantees, the expiry model, the
enumeration and subscription records, the published limits, whether the store
was probed, and the support level of every capability.

Nothing else in this repository can answer that for *your* deployment. The
capability matrix in the README is generated from committed snapshots taken
against the pinned integration stack, so it says what a named backend answered
on a named day; a backend-configured retention or an unknown durability depends
on the configuration in front of you.

The rendering is the one the matrix is generated from, reached through `kvtest`
rather than copied, so the two cannot drift.

## What it will not do

**It never empties a store.** No clear, no flush, no drop, whatever flags might
guard one. A verb that empties a shared cache from a command line is not a verb
this tool offers. The four remote drivers each require an `AllowFlush`
configuration field before they will do it at all, and this tool does not set
it.

**It provisions nothing**, which is the driver report's first rule for a driver and is
no weaker for an operator tool.

**It does not expose the native escape hatch.** `Client()` and
`NativeClientOf` exist so that a program can send a command this library does
not model; a command-line tool that surfaced them would be a second `redis-cli`
with none of `redis-cli`'s care.

**It refuses a write or a delete against an address that is not on this
machine** unless `-allow-nonlocal` is given. A loopback address is provably
nobody else's; anything else may be a colleague's development server or, on a
bad day, something real. The refusal happens before anything is dialled, so a
server that is unreachable is refused for the same reason as one that answers.

Which schemes are in-process is a table in the tool rather than a rule read off
the string, because the host position means different things: `memory://` puts a
selector there and `file://` the first segment of a relative path. A scheme the
tool has never heard of is treated as remote, and a test makes a driver joining
the bundle a decision here rather than a default.

## There is no conformance verb

Section 36's verb list has none, the design asks for none from this tool
anywhere else, and the suite cannot be run in process at all: its entry point
takes a concrete `*testing.T`, `testing.TB` carries an unexported method no
package outside `testing` can implement, and `testing.MainStart`'s first
parameter is an unexported interface naming an unexported type. Inverting the
suite into a reporter-driven engine would be a rewrite of the suite rather than
a wrapper around it.

That the tool ships none is asserted by a test over its help output, so the
question stays answered after the people who answered it have gone.

## `bench-smoke` is not `make bench-smoke`

The `make` target runs Go benchmarks over every module. This verb does a few
hundred round trips against the deployment in front of you and prints the time
per pair, so that "is it slow" has a number beside it. It writes, so it is held
to the same locality rule as `set` and `delete`, and it removes what it wrote.
