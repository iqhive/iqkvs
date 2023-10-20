package hash_test

import (
	"runtime"
	"testing"

	"github.com/iqhive/iqkvs/internal/hash"
)

// benchHashers returns one instance of each implementation, in a fixed order so
// that two runs of the benchmark produce comparable output. The seeded and
// unseeded constructors are not both listed because they run the same code.
func benchHashers() []struct {
	name string
	h    hash.Hasher
} {
	return []struct {
		name string
		h    hash.Hasher
	}{
		{"maphash", hash.NewMaphash()},
		{"xxh3", hash.NewXXH3()},
		{"wyhash", hash.NewWyHash()},
		{"mix64", hash.NewMix64Hasher()},
	}
}

// benchKeySizes are the key lengths this benchmark reports.
//
// Eight and sixteen bytes are what an integer or a short identifier costs, and
// they are the sizes at which the fixed cost of a hash function dominates.
// Sixty-four bytes is a namespaced key of ordinary length. Two hundred and
// fifty-six bytes is a long key, and it is past the point where XXH3 switches
// to its accumulator loop, so it is the first size at which the algorithms are
// doing genuinely different amounts of work per byte.
func benchKeySizes() []int { return []int{8, 16, 64, 256} }

// BenchmarkHasher measures each implementation over each key size.
func BenchmarkHasher(b *testing.B) {
	for _, c := range benchHashers() {
		c := c
		{
			b.Run(c.name, func(b *testing.B) {
				for _, n := range benchKeySizes() {
					n := n
					{
						key := make([]byte, n)
						for i := range key {
							key[i] = byte(i*31 + 7)
						}
						s := string(key)

						b.Run("bytes/"+itoa(n), func(b *testing.B) {
							b.SetBytes(int64(n))
							b.ReportAllocs()
							var sink uint64

							for remaining := b.N; remaining > 0; remaining-- {

								sink += c.h.Bytes(key)

							}

							runtime.KeepAlive(sink)
						})
						// The string path is measured separately because it is the one
						// the engines use most and the one that would show a hidden
						// conversion: a hasher that copies its argument to a slice
						// allocates here and nowhere else.
						b.Run("string/"+itoa(n), func(b *testing.B) {
							b.SetBytes(int64(n))
							b.ReportAllocs()
							var sink uint64

							for remaining2 := b.N; remaining2 > 0; remaining2-- {

								sink += c.h.String(s)

							}

							runtime.KeepAlive(sink)
						})
					}
				}
			})
		}
	}
}

// itoa keeps the benchmark names free of fmt, which would allocate inside the
// name and, more importantly, is banned on the library side of this module.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
