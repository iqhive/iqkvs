# Upgrades and deprecation

## Versions

Every module here follows semantic versioning and is tagged independently, so
`driver/redis` can reach `v1.2.0` while `middleware/tiered` is on `v0.4.0`.
That is what lets a driver ship a fix without a release of everything.

Independent tags create one problem, and the answer to it is
`compatibility.json`: the manifest saying which versions of these modules are
known to work together. Modules tagged independently can otherwise be combined
in ways nobody built or tested, and the manifest is what says which set was.

The release process checks it rather than trusting it. Every module's
requirement on the root is held to the version being released, every module is
built and made tidy **outside** the workspace against that root, and a mismatch
fails the release rather than reaching a consumer.

## Before v1

The root is `v0.x` and the API is not frozen. A minor version may change an
exported name, and `CHANGELOG.md` says what changed and what to do about it.

What does not change before v1, because changing it would make the library a
different one: a miss is `(value, found, err)` and never an error; a TTL is
strictly positive; the caller owns the bytes a read returns unless the method
name says otherwise; a store does not claim a capability it cannot honour.

## After v1

The compatibility promise applies to the root module's exported surface, and
`apidiff` runs in CI and blocks a change that breaks it.

- **A deprecation lasts at least two minor versions.** The identifier keeps
  working, is marked `Deprecated:` with what to use instead, and is removed no
  earlier than the second minor release after that.
- **A removal is a major version**, for the module that removes it.
- **An envelope format change is a versioned migration.** The stored bytes carry
  their format version — the value envelope, the image header, the AEAD envelope
  — so an old value is read correctly or refused clearly, never misread. A change
  that could misread an old value is not shipped without a migration path and a
  release note that names it.

## Go versions

The policy is the two most recent major Go releases, which is what the module
files require and what the test matrix runs. A new Go release does not become
a requirement until the older of the two is out of support, so a program is
never forced to upgrade its toolchain by a patch release here.

The standard library is adopted deliberately rather than eagerly: a new
standard library API is used once both supported Go versions have it, so a
minor release here never raises the floor.

## Upgrading

1. Read `CHANGELOG.md` for every module you use, not only the root. The entries
   are per module and a driver's may matter more than the root's.
2. Check `compatibility.json` for the set you are moving to, rather than
   bumping one module and hoping.
3. Run your own `Require` calls. If a store's descriptor changed — a capability
   it no longer claims, a durability that is now reported more honestly — the
   check fails at startup, which is the point of having written it.
4. Re-read any performance figure you depend on from the generated tables
   rather than from memory. Nothing on these pages is a number somebody typed.

## Deprecated already

`legacy` is deprecated by design. It exists for the duration of a migration off
the incumbent, IQ Hive's earlier internal key-value package, and is removed
when that migration completes (the legacy adapter scope). Nothing new should be written against its
interface.
