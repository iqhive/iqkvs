# Warm restart with images

A process restart throws away a table that took seconds to build. An **image**
is that table written to a stream and read back, so the next process starts warm.

```go
store := memory.NewBalanced(memory.Config{})

if imager, ok := iqkvs.FeaturesOf(store).Imager(); ok {
	f, err := os.Create("/var/lib/myapp/cache.image")
	if err != nil {
		log.Fatal(err)
	}
	if err := imager.SaveImage(ctx, f); err != nil {
		log.Fatal(err)
	}
	if err := f.Close(); err != nil {
		log.Fatal(err)
	}
}
```

and on the way back up:

```go
store := memory.NewBalanced(memory.Config{})

if imager, ok := iqkvs.FeaturesOf(store).Imager(); ok {
	f, err := os.Open("/var/lib/myapp/cache.image")
	if err == nil {
		defer f.Close()
		if err := imager.LoadImage(ctx, f); err != nil {
			// A corrupt image left the store exactly as it was. Carry on cold.
			log.Printf("starting cold: %v", err)
		}
	}
}
```

`CapImage` says whether a store has one. Both memory engines do; the remote
drivers do not, because the data is the server's.

## Loading from a file

When the image is a file, the memory engines' own `LoadImageFile` is the better
way back up:

```go
store := memory.NewBalanced(memory.Config{})
source, err := store.LoadImageFile(ctx, "/var/lib/myapp/cache.image")
if err != nil {
	log.Printf("starting cold: %v", err)
}
log.Printf("loaded the image from the %v", source) // mapped, or heap
```

On Linux, macOS and the BSDs it reads the file through a read-only memory map,
checks it where it lies, and releases the map before returning; everywhere else
it reads the file into memory, and the returned `ImageSource` says which. The
map saves the copy of the whole file that `LoadImage` makes into a buffer before
it can check a byte, so a large image is held once rather than twice while it
loads.

It does not make a load instant. Every key and value is copied out of the image
into the store and the store's index is built from them, so a load takes time in
proportion to the image either way; that copy is what makes it safe to release
the map, and what makes a write after the load a write to the store rather than
to the file. A load that could begin serving before it had read every entry
would need the index in the file, which is a format change and a decision
the image format leaves open.

## An image is a snapshot, not a journal

This is the sentence to hold on to. An image is the contents at one moment. It
is not a write-ahead log, it does not make a memory store durable, and the
store's `Durability` stays exactly what it was. A process that saves an image
every minute and dies after thirty seconds loses thirty seconds.

If you need the write to survive, you need a store whose descriptor says so —
`driver/file`, or a remote backend — not an image.

## What the format promises

- **It is versioned, checksummed and endianness-tagged.** Every number in an
  image is big-endian, so a machine of one architecture reads what a machine of
  another wrote, and that is tested on a big-endian platform rather than assumed.
- **A corrupt image returns `ErrCorrupt` and changes nothing.** The store is
  exactly as it was, which is why the example above can carry on cold.
- **Arbitrary bytes never panic the loader.** Nothing is sized from a length the
  file claims about itself; the reader derives what it needs from the bytes it
  actually received. A fuzz target feeds it random input on every run.
- **Loading replaces the contents in one publication.** A reader sees the old
  contents or the new ones, never a mixture.
- **Watchers get a reset event.** No sequence of change notifications describes
  "everything is different now", so the store says exactly that, and a watcher
  that cares re-reads what it needs.

## What it does not promise

**Compatibility with another library's dump.** It is this repository's format
and nothing else reads it.

**A stable format across major versions.** A format change requires a versioned
migration ([versioning](versioning.md)), and the version in the header is what
makes an old image readable or an honest error.

**That the keys are still wanted.** An image restores what was there, including
entries whose usefulness expired with the process that saved them. Expiries are
in the image and are honoured on load, so anything already expired is gone; a
cache of things that are merely stale is your problem to reason about.

## When to use it

A store whose contents are expensive to rebuild and cheap to re-derive if wrong:
a lookup table, a compiled configuration, a warm cache in front of a slow
service. Save on a clean shutdown, load on start, and treat a failure to load as
an ordinary cold start rather than an error to abort on.

## Where it is decided

the image format chose the format and says what it rejected: a generic
serialisation of entries, which is portable across layouts and slow to load, and
no image support at all.
