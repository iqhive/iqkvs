// Package generic is the in-process store for typed keys and values.
//
// [NewReadMostly] and [NewBalanced] are the two engines of the parent package
// re-expressed over type parameters: the same shard structures, the same
// copy-on-write and read-write-mutex trade, the same expiry and the same
// statistics, holding a K and a V instead of a string and a slice of bytes. A
// caller whose keys and values are already Go values therefore stops encoding
// them on the way in and decoding them on the way out.
//
// # What this costs, before anything else
//
// The saving is real and so is the bill, and the bill is easy to miss because
// nothing about it appears at the call site.
//
// A byte engine traces exactly two pointers per entry whatever it holds: the
// key's data pointer and the value's. Here the collector traces whatever K and
// V contain, once per entry, for as long as the entry exists. A store of
// [string]int traces one; a store of [string]*Route traces two; a store of
// [string]struct{Name string; Tags []string} traces three, and every one of
// them is chased on every mark phase. At ten million entries that is the
// difference between a store the collector walks past and a store that sets
// the pace of every collection in the process. [DescribeType] reports the
// count for a type before you construct anything, [Descriptor] reports it for
// the store you did construct, and [Config.RequirePointerFree] refuses to
// build one whose entries are traced at all.
//
// A value is stored as the caller handed it over. For a pointer-free V that is
// a complete copy, because assigning a pointer-free value copies all of it.
// For any other V the store and the caller share whatever it points at, and a
// caller who mutates a value they stored has mutated the store. [Config.CloneValue]
// is how that ownership is restored, at the price of a call and whatever
// copying it does on every write and on every read.
//
// When V has to carry a payload, the discipline that keeps the table itself
// pointer-free is to store a dense index rather than the payload: a uint32 into
// a side slice that owns the payloads, so the collector traces one slice header
// for the whole store instead of one pointer for every entry. It costs an
// indirection per read and a scheme for reusing indices, and it is the
// difference between a table the collector walks and one it does not.
//
// This store is not an [iqkvs.Store]. It takes no context, publishes no watch
// events, has no batch and no versions, and cannot be wrapped by the
// middleware, namespace or emulation packages, because every one of those is
// defined over the portable byte interface. Nothing remote can implement it
// either: a network needs bytes, which is the encoding this package exists to
// avoid. If any of that is needed, the byte engines with [iqkvs.Typed] are the
// answer and this package is not.
//
// It offers two table structures: the two the parent package ships as its
// defaults. Every other kind in [memory.EngineKinds] is a byte table, whose
// arenas, fingerprints and packed columns hold bytes by construction; none of
// them can hold a V, and naming one here would offer a bake-off this package
// cannot run. A configuration that names one is refused rather than quietly
// given something else.
//
// # Keys
//
// A key behaves exactly as a map key of the same type does: it is compared
// with ==, a key containing a not-a-number never matches itself, and an
// interface key holding a value that cannot be compared panics, in both cases
// at the same point a plain map would. How it is hashed is the caller's
// choice, through [memory.Config.Hasher]. Left nil, every comparable K is
// hashed with the standard library's hash/maphash under a seed drawn at
// construction, so a set of keys that collides in one process is not portable
// to another. A hash.Mix64Hasher hashes one machine word with the finaliser
// criterion 3 names for integer-shaped keys, and a store built with it
// refuses at construction any key type that is not one word, rather than
// hashing it badly. [Config.Validate] says which hashers this store accepts.
//
// # Choosing between the two
//
// The crossover is the parent package's: [NewReadMostly] wins at roughly a
// hundred thousand reads per write and loses badly at ten, because its write
// copies a shard. What changes here is the size of that copy. A shard of a
// byte engine copies map entries of two words each; a shard here copies map
// entries the size of K plus V, so a store of large structs pays a larger
// write for the same number of keys, and a store of pointers to them pays the
// smaller write and the larger mark.
package generic
