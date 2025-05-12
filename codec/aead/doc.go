// Package aead encrypts stored values.
//
// A value transformer in this library is a [codec.Transform], and [codec.Chain]
// puts one in front of any codec. This package is two of them, AES-GCM and
// ChaCha20-Poly1305, over a keyring that makes rotation possible without
// rewriting a store.
//
// # What encryption costs a store
//
// The backend can no longer read what it holds, so a typed store over an
// encrypted codec loses counters, value comparison, borrowed reads and images:
// an increment of ciphertext is not an increment, and a comparison against it
// compares nothing a caller means. the codec contract records the rule and the descriptor
// says which capabilities went, so a caller reads the store rather than
// reasoning about the codec they passed.
//
// # What is authenticated
//
// Every value carries a version byte, the identifier of the key that wrote it,
// a fresh nonce and the sealed bytes. The version and the identifier are the
// associated data, so changing either is caught rather than misread, and the
// key itself is what the tag is computed with, so a value sealed under one key
// does not open under another even when both are in the ring.
//
// # What is not: where and when a value was written
//
// Nothing binds a sealed value to the store key it was written under, or to
// when it was written. A [codec.Transform] is handed the bytes of a value and
// nothing else, and a typed store hands its codec the value and nothing else,
// so the store key is not in the associated data and cannot be put there by
// this package. A value that opens proves that somebody holding a key in the
// ring sealed those bytes, not that they were sealed for this key, or that
// they are the latest bytes sealed for it.
//
// So whoever can write to the backend, holding no key at all, can:
//
//   - copy or move a sealed value to another key, including one under another
//     namespace's prefix, where it opens as that key's value;
//   - swap the values of two keys;
//   - put back a value a key held before, which opens as if it had never been
//     replaced; and
//   - delete a value, which then reads as a miss.
//
// None of these is refused or reported, by Reverse or by the typed store. What
// such a writer cannot do is read a value, change one so that it still opens,
// or seal one of their own, and a value does not open under a keyring without
// the key that sealed it.
//
// Where that matters, the application closes it:
//
//   - Put the key in the value. A type that carries the key it is stored under,
//     or a digest of it, compared after every read with the key it was read
//     under, refuses a value moved or copied from another key; the sealed
//     value cannot be edited to pass the comparison. The example
//     Example_carryingTheKeyInTheValue shows both the move and the check.
//   - Put a version in the value against a replay. A counter or a time in the
//     value, checked against a record that the backend's writers cannot
//     change, refuses an older value put back. Binding the store key would not
//     stop this either, because an older value of a key was sealed for the
//     same key.
//   - Keep values that must not be interchangeable under separate keyrings,
//     one for each tenant for instance, so that one's values do not open
//     under the other's transform.
//   - Limit who can write to the backend. This package protects the contents
//     of each value, not the arrangement of values in a store.
//
// # Rotation
//
// A new key becomes Primary and the old one moves to Previous. New values name
// the new key, old values keep naming the old one, and both read. Nothing is
// rewritten: a store-wide rewrite is a write to every key in the store, which
// is a cost and a risk a caller owns rather than something a library does when
// a configuration changes. [Rewrite] is how a caller asks for one, over an
// enumeration they choose, with a compare-and-swap per value so that nothing
// somebody else wrote in the meantime is lost.
//
// Retiring a key is dropping it from the ring. Values it wrote then fail to
// open, which is the point: what stops those values being read is the key
// being gone rather than a policy somebody remembered. The refusal does not
// name the key a value needs, since the name is read out of the stored bytes
// and keys and values never appear in error text; the identifier is in the
// clear in the stored value, after the version byte and its own length.
//
// # Keys in output
//
// Nothing here prints key material or a key identifier, under any of package
// fmt's verbs, through either standard log handler, or as JSON. The identifier
// is held back as well as the material: it is not a secret, and it names which
// of an organisation's keys is in use, which is what an attacker reads a log to
// learn.
package aead
