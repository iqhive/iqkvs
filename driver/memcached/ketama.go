package memcached

import (
	//nolint:gosec // MD5 is the hash the ketama algorithm is defined in terms of; changing it would move every key
	"crypto/md5"
	"hash/crc32"
	"sort"
)

// placement decides which of a store's servers owns a key.
//
// It is an interface because this driver has to be able to place a key two
// ways. The three clients written here use ketama, which is what section 32
// names. The maintained client uses something else, and the connection this
// driver opens beside it for the commands that client cannot express has to
// place a key exactly where that client would, or the diagnostic would ask a
// server that does not hold it and report an item that exists as missing.
type placement interface {
	// pick returns the index of the server that owns a key.
	pick(key string) int
	// name identifies the rule, for the descriptor and for a test.
	name() string
}

// ketamaPointsPerServer is how many points on the ring each server occupies.
//
// One hundred and sixty, which is what libketama uses and therefore what every
// other client that claims ketama compatibility uses. It is not a tuning knob:
// a different number is a different ring, and a client using a different
// number would route the same key to a different server, which presents as a
// cache that has lost everything rather than as an error.
const ketamaPointsPerServer = 160

// ketamaHashesPerServer is how many digests produce those points.
//
// Each MD5 digest is sixteen bytes and yields four points of four bytes each,
// so forty digests give the hundred and sixty.
const ketamaHashesPerServer = ketamaPointsPerServer / 4

// ketamaPoint is one position on the ring and the server that owns it.
type ketamaPoint struct {
	hash  uint32
	index int
}

// ketamaRing distributes keys over servers by consistent hashing.
//
// Consistent hashing rather than a modulus, because a modulus over the number
// of servers moves almost every key when a server is added or removed, and
// moving a key in a cache means the value is gone. The ring moves only the keys
// the departed server held.
//
// It is the distribution section 32 names for the meta client, and this
// driver uses it for all three of the clients written here. What the maintained
// client does is a different question with a different answer, which
// MAPPING.md states and a test pins, because two clients that disagree about
// where a key lives are two caches rather than one.
type ketamaRing struct {
	points  []ketamaPoint
	servers []string
}

// newKetamaRing builds the ring for a list of servers.
//
// The order of the list does not matter: each server's points are derived from
// its address alone, so two clients configured with the same servers in
// different orders agree about every key.
func newKetamaRing(servers []string) *ketamaRing {
	r := &ketamaRing{servers: servers}
	if len(servers) <= 1 {
		// One server owns every key, and a ring for it would be a hundred and
		// sixty points that all answer the same question.
		return r
	}
	r.points = make([]ketamaPoint, 0, len(servers)*ketamaPointsPerServer)
	for index, address := range servers {
		for run := range ketamaHashesPerServer {
			digest := ketamaDigest(address + "-" + itoa(run))
			for slot := range 4 {
				r.points = append(r.points, ketamaPoint{
					hash:  ketamaWord(digest[slot*4 : slot*4+4]),
					index: index,
				})
			}
		}
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i].hash < r.points[j].hash })
	return r
}

// name identifies the rule.
func (r *ketamaRing) name() string { return "ketama" }

// pick returns the index of the server that owns a key.
func (r *ketamaRing) pick(key string) int {
	if len(r.servers) <= 1 {
		return 0
	}
	digest := ketamaDigest(key)
	want := ketamaWord(digest[:4])
	// The first point at or after the key's own position owns it, and a key
	// past the last point wraps to the first, which is what makes it a ring.
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= want })
	if i == len(r.points) {
		i = 0
	}
	return r.points[i].index
}

// ketamaDigest is the hash the algorithm is defined in terms of.
//
// MD5, which is not a security choice and must not be changed for one: the
// points on the ring are the digest's bytes, so a different hash is a different
// ring and every key moves to a different server.
func ketamaDigest(s string) [16]byte {
	//nolint:gosec // not a security decision: see the doc comment
	return md5.Sum([]byte(s))
}

// ketamaWord reads four digest bytes as one little-endian position.
//
// Little-endian because libketama reads them that way, and the byte order is
// part of the ring for the same reason the hash is.
func ketamaWord(b []byte) uint32 {
	return uint32(b[3])<<24 | uint32(b[2])<<16 | uint32(b[1])<<8 | uint32(b[0])
}

// itoa renders a small non-negative number without reaching for strconv, which
// would allocate on a path that builds a ring of thousands of points.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// modulus places a key the way the maintained client does.
//
// It is that client's rule written out here rather than called, because the
// client does not expose it: ServerList.PickServer takes the remainder of a
// CRC over the number of servers. Mirroring it is what makes the connection
// this driver opens beside that client ask the server the client would have
// asked. It is not used to place any of this driver's own traffic, and it must
// not be: a modulus moves almost every key when a server is added or removed,
// which in a cache means the values are gone.
type modulus struct{ servers int }

// newModulus builds the maintained client's placement for a list of servers.
func newModulus(servers []string) *modulus { return &modulus{servers: len(servers)} }

// name identifies the rule.
func (m *modulus) name() string { return "crc32 modulus" }

// pick returns the index of the server that owns a key.
func (m *modulus) pick(key string) int {
	if m.servers <= 1 {
		return 0
	}
	//nolint:gosec // the remainder of a CRC is a distribution rather than a security decision
	return int(crc32.ChecksumIEEE([]byte(key)) % uint32(m.servers))
}
