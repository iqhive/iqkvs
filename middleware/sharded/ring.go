package sharded

import (
	"sort"
	"strconv"
)

// DefaultReplicas is how many points each member is given on the ring.
//
// It is the smoothing factor of a consistent hash, and nothing else: more
// points make the shares of the key space more even and cost memory and one
// extra step of a binary search. A hundred and twenty-eight over eight members
// keeps the largest share within a few percent of the smallest, which is close
// enough that a workload's own key distribution dominates it.
const DefaultReplicas = 128

// ringSalt separates this ring's point hashes from any other use of the same
// hash function, so that a key and a point that happen to be the same string
// do not land on the same number.
const ringSalt = "iqkvs/sharded\x00"

// ring places keys on members by consistent hashing.
//
// It is the package's own and not the caller's. A ring a caller supplies is a
// ring a caller changes, and changing it moves every key that it moves: that
// makes placement a data-placement decision rather than a tuning knob, and the
// only safe way to change it is to build a second store and migrate through a
// mirror.
type ring struct {
	// hashes are the point hashes in ascending order, and owners[i] is the
	// member owning hashes[i]. Two parallel slices rather than a slice of
	// structs, because the search only ever reads the hashes and this keeps
	// the scanned bytes to eight per point.
	hashes []uint64
	owners []int

	members int
}

// newRing builds the ring for a fixed number of members.
func newRing(members, replicas int) *ring {
	r := &ring{
		hashes:  make([]uint64, 0, members*replicas),
		owners:  make([]int, 0, members*replicas),
		members: members,
	}

	type point struct {
		hash  uint64
		owner int
	}
	points := make([]point, 0, members*replicas)
	var buf []byte
	for member := range members {
		for replica := range replicas {
			buf = append(buf[:0], ringSalt...)
			buf = strconv.AppendInt(buf, int64(member), 10)
			buf = append(buf, '#')
			buf = strconv.AppendInt(buf, int64(replica), 10)
			points = append(points, point{hash: fnv1a(string(buf)), owner: member})
		}
	}
	sort.Slice(points, func(i, j int) bool {
		if points[i].hash != points[j].hash {
			return points[i].hash < points[j].hash
		}
		// A collision between two members' points would otherwise make
		// placement depend on the order the sort happened to settle on, which
		// is not a property a hash ring is allowed to have.
		return points[i].owner < points[j].owner
	})
	for _, p := range points {
		r.hashes = append(r.hashes, p.hash)
		r.owners = append(r.owners, p.owner)
	}
	return r
}

// memberFor returns the member a key belongs to.
//
// The first point at or after the key's hash owns it, wrapping at the end,
// which is the placement every consistent hash uses and the reason adding a
// member moves one member's share of the keys rather than all of them.
func (r *ring) memberFor(key string) int {
	if r.members == 1 {
		return 0
	}
	h := fnv1a(key)
	i := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= h })
	if i == len(r.hashes) {
		i = 0
	}
	return r.owners[i]
}

// fnv1a is the 64-bit FNV-1a hash of a string.
//
// Written out rather than taken from hash/fnv because that package's
// constructor allocates a hash.Hash64 on the heap per call and placement is on
// every operation's path. It is the same function: the same offset basis, the
// same prime, the same order of the exclusive-or and the multiply.
//
// It is not a hash a key can be recovered from and it is not meant to resist
// anybody choosing keys to collide. A caller whose keys come from an adversary
// has a key-distribution problem this ring cannot solve, and picking a keyed
// hash here would change placement between processes, which is the one thing a
// shard router may never do.
func fnv1a(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

// placement names the function keys are placed with, for the descriptor.
//
// The descriptor says it rather than leaving a reader to find it in the source,
// because two stores built by different versions of this package must place
// keys identically or a migration silently loses them, and the only way a
// caller can check that is to read what each one says it does.
func (r *ring) placement(replicas int) string {
	return "keys are placed by FNV-1a/64 on a ring of " + strconv.Itoa(replicas) +
		" points per member over " + strconv.Itoa(r.members) + " members"
}
