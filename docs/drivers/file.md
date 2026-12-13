# The file driver

`driver/file` keeps each value in a file in a directory. It is in the root
module and needs nothing but the standard library, so a program that uses it
takes no dependency at all.

```go
store, err := file.Open(ctx, file.Config{Dir: "/var/lib/myapp/cache"})
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

Or by connection string, where `file:///var/lib/myapp/cache` is the path and
the parameters are the fields below.

## What it is for

A single process that wants its data to survive a restart without running a
server: a command-line tool, an agent on a machine, a desktop program, a test
that wants real durability. It is Tier 1, which means it is maintained on the
same terms as the remote drivers and its conformance mapping is checked against
a running store.

## What it is not for

**Two processes.** The directory is locked, by an advisory lock on Unix and by
a lock file elsewhere, and a second `Open` fails rather than corrupting
anything. That is a refusal and not a limitation to work around:
`BreakStaleLock` exists for the single-process tool whose previous run was
killed, and using it where two processes might race is how two writers end up
in the same directory.

**A large key space.** Every key is a file. A directory of a million files is a
filesystem problem before it is a storage problem, which `Fanout` exists to
spread over subdirectories and does not solve.

**Enumeration in key order.** The filename is a digest of the key, so a scan
visits digests. `Ordered: true` makes the order deterministic between runs by
sorting each listing, which is digest order and not key order. The descriptor
says `Unordered` either way, so `Require` refuses a caller who needs a sorted
scan.

## What a write costs, and what a crash costs

A write is a temporary file, an `fsync`, and a rename. The rename is atomic on
every filesystem this runs on, so a crash never leaves a half-written value: a
reader sees the old value or the new one.

A deletion removes the file and then flushes its directory, because without that
flush a power cut can bring the key back after `Delete` returned. `DeleteMany`,
`DeletePrefix` and `Clear` flush each directory once, after the last file has
gone from it. If the flush fails the error is ambiguous: the key is gone now and
may return after a crash. The first write into a new `Fanout` subdirectory also
flushes the directories above it, so it costs up to three more flushes than the
writes that follow.

`Sync` decides what a crash costs beyond that, and it defaults to on:

| `Sync` | A write that returned has reached | `Durability` in the descriptor |
|---|---|---|
| `true` (default) | the disk | `Fsynced` |
| `false` | the operating system | `OSBuffered`, and a note saying so |

Turning it off is faster and the descriptor stops claiming the write is safe.
That is the whole trade and it is visible to `Require`, so a program that needs
`MinDurability: iqkvs.Fsynced` is refused at startup rather than surprised by a
power cut.

## Expiry

A TTL is stored as a unix second inside the value's own envelope, and it is
enforced on read. A key past its expiry is gone from a caller's point of view
while its file is still there until a sweep or an overwrite reclaims it. The
descriptor reports `NativeCoarse` with a one-second resolution, rounded up, so
a key never disappears earlier than asked.

## The fields worth knowing

| Field | What it does |
|---|---|
| `Dir` | the directory, created if absent |
| `Fanout` | 0 to 3 levels of two-character subdirectories, to keep any one directory small |
| `Sync` | fsync each write or deletion and its directory before returning; default on |
| `Ordered` | sort each directory listing, for a deterministic enumeration order |
| `ReadOnly` | open without the write lock and refuse every write |
| `BreakStaleLock` | take a lock left behind by a dead process; single-process tools only |
| `MaxKeyBytes`, `MaxValueBytes` | narrow the format's own limits |
| `DirMode`, `FileMode` | permissions for what is created |
| `Name` | a name in the descriptor, for telling two stores apart |

## Where the detail is

[`driver/file/MAPPING.md`](https://github.com/iqhive/iqkvs/blob/main/driver/file/MAPPING.md)
is the conformance mapping: what every portable operation becomes at the
filesystem, what support level it has, and what the driver refuses. It is
written for somebody auditing the driver, and it is held to a running store by
`kvtest.CheckMapping`, so it cannot drift from the code without a test going
red.
