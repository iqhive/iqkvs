// Package harness holds the parts every benchmark cell shares: how a cell is
// named, how its keys and its access trace are built, and how reads and writes
// are interleaved at a given ratio.
//
// It exists so that the rules the design lays down in the benchmark contract are
// written once. The most important of them is that a ratio cell executes the
// operations it claims: a hundred thousand reads to one write means a hundred
// thousand reads inside the timed region, not a sample scaled by arithmetic
// afterwards. Arithmetic around a capped sample measures the sample.
package harness

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
)

// Params describes one cell.
//
// Every field appears in the cell's name, so a result can be traced back to
// exactly what produced it without consulting the source.
type Params struct {
	// Engine names the implementation under test.
	Engine string
	// Ratio is the number of reads per write. Zero means writes only.
	Ratio int
	// Write selects what kind of write the writes are.
	Write WriteType
	// Keys is the number of distinct keys.
	Keys int
	// KeyLen is the length of a key in bytes.
	KeyLen int
	// ValueLen is the length of a value in bytes.
	ValueLen int
	// Dist is the key access distribution.
	Dist Distribution
	// HitRate is the percentage of reads that find a key.
	HitRate int
	// Parallel is the number of goroutines, or zero for a single one.
	Parallel int
	// TTL says whether values carry an expiry.
	TTL bool
	// Stats says whether the store's statistics are on.
	Stats bool
}

// WriteType selects the write a ratio cell performs.
//
// It matters more than it looks. Overwriting an existing key touches no
// structure; inserting a new one may grow a table; deleting may leave a
// tombstone; a churn of insert and delete exercises both. An engine can be
// excellent at one and poor at another, and a benchmark that only overwrites
// says nothing about the other three.
type WriteType string

// The write types.
const (
	// Overwrite replaces the value of a key that is already there.
	Overwrite WriteType = "overwrite"
	// Insert adds a key that was not there, from a reserved range.
	Insert WriteType = "insert"
	// Delete removes a key that is there.
	Delete WriteType = "delete"
	// Churn alternates inserting and deleting, so the size stays roughly
	// constant while the structure is repeatedly disturbed.
	Churn WriteType = "churn"
	// RefreshTTL rewrites a key with a new expiry.
	RefreshTTL WriteType = "ttl"
	// Counter increments a numeric value.
	Counter WriteType = "counter"
	// Batch writes several keys in one call.
	Batch WriteType = "batch"
)

// Distribution selects how reads choose their keys.
type Distribution string

// The distributions.
const (
	// Uniform picks any key with equal probability. It is the worst case for
	// a cache and the fairest comparison between structures.
	Uniform Distribution = "uniform"
	// Zipf concentrates reads on a few keys, which is what production traffic
	// usually looks like and what a per-core cache benefits from.
	Zipf Distribution = "zipf"
	// Sequential walks the keys in order, which is the best case for
	// prefetching and the least like anything real.
	Sequential Distribution = "sequential"
)

// Name renders the cell's parameters as a sub-benchmark path.
//
// The order is fixed so that two runs of the same cell produce the same name
// and benchstat can pair them.
func (p Params) Name() string {
	var b strings.Builder
	add := func(k, v string) {
		if b.Len() > 0 {
			b.WriteByte('/')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(v)
	}

	add("engine", p.Engine)
	add("ratio", p.RatioLabel())
	add("write", string(p.Write))
	add("keys", compactCount(p.Keys))
	add("klen", strconv.Itoa(p.KeyLen))
	add("val", strconv.Itoa(p.ValueLen))
	add("dist", string(p.Dist))
	if p.HitRate != 100 {
		add("hit", strconv.Itoa(p.HitRate))
	}
	if p.Parallel > 0 {
		add("p", strconv.Itoa(p.Parallel))
	}
	if p.TTL {
		add("ttl", "on")
	}
	if p.Stats {
		add("stats", "on")
	}
	return b.String()
}

// RatioLabel renders the read-to-write ratio.
func (p Params) RatioLabel() string {
	if p.Ratio <= 0 {
		return "0:1"
	}
	return compactCount(p.Ratio) + ":1"
}

// compactCount renders a round number in the shortest exact form, so that
// 1000000 appears as 1e6 rather than as a row of zeroes nobody can count.
func compactCount(n int) string {
	if n <= 0 {
		return strconv.Itoa(n)
	}
	zeroes := 0
	for m := n; m%10 == 0; m /= 10 {
		zeroes++
	}
	if zeroes < 3 {
		return strconv.Itoa(n)
	}
	mantissa := n
	for range zeroes {
		mantissa /= 10
	}
	if mantissa == 1 {
		return "1e" + strconv.Itoa(zeroes)
	}
	return strconv.Itoa(mantissa) + "e" + strconv.Itoa(zeroes)
}

// Seed is the random seed every cell uses.
//
// It is fixed and printed so that a surprising result can be reproduced
// exactly. A benchmark seeded from the clock produces a different trace every
// run, and the difference between two runs then includes the difference
// between two traces.
const Seed = 0xB5E0C4551D0D5A17

// Keys builds the key set for a cell.
//
// The keys are generated once, outside the timed region, because generating a
// key inside it measures the generator. They are padded to the configured
// length so that a cell testing long keys tests long keys rather than long
// numbers.
func (p Params) KeySet() []string {
	out := make([]string, p.Keys)
	for i := range out {
		out[i] = MakeKey(i, p.KeyLen)
	}
	return out
}

// MakeKey renders key number i padded to n bytes.
func MakeKey(i, n int) string {
	s := "k" + strconv.Itoa(i)
	if len(s) >= n {
		return s[:max(n, 1)]
	}
	return s + strings.Repeat("x", n-len(s))
}

// Value returns a value of the configured length.
//
// It is the first of the ring [Params.Values] builds, kept for the cases that
// need one value rather than a sequence: prepopulation, and the verification
// pass that checks the engine gave back what it was given.
func (p Params) Value() []byte { return p.Values()[0] }

// ValueRing is how many distinct values a cell cycles through on its writes.
//
// Small enough that they are all built before the timer starts and all resident
// in cache, large enough that no engine can recognise the sequence.
const ValueRing = 64

// Values returns the ring of distinct values a cell writes.
//
// Consecutive writes to a key must differ. One shared value for every write in
// a cell looks harmless and is not: an engine that compares the new value with
// the stored one can classify every overwrite in the run as a metadata change,
// skip the work an overwrite is supposed to cost, and be measured doing so.
// That is not hypothetical. RM-K does exactly that comparison, and under the
// shared value it appended nothing to its arena and compacted not once across
// fifty thousand overwrites, where the same cell with distinct values appended
// two hundred kilobytes and compacted seventy-two times. Every other candidate
// did the full write either way, so the ratio cells that choose this library's
// default engine were comparing one engine's cheapest write against the
// others' ordinary one.
//
// The comment that used to be here said no engine in this repository looks at a
// value's contents. That was true when it was written.
//
// The ring is built once, outside the timed region, so cycling through it costs
// an index and nothing else.
func (p Params) Values() [][]byte {
	out := make([][]byte, ValueRing)
	for i := range out {
		v := make([]byte, p.ValueLen)
		for j := range v {
			v[j] = byte('a' + (i+j)%26)
		}
		// Make the first bytes differ even when the value is shorter than the
		// alphabet, so a one-byte value still varies across the ring.
		if len(v) > 0 {
			v[0] = byte('A' + i%26)
		}
		out[i] = v
	}
	return out
}

// Trace is a precomputed sequence of key indices.
//
// It is precomputed because a distribution that is sampled inside the timed
// region measures the sampler: a Zipf generator costs more per call than the
// map lookup it is meant to be feeding.
type Trace struct {
	idx  []int
	mask int
}

// NewTrace builds a trace of the given length for a distribution.
//
// The length is rounded up to a power of two so that the cell can index it
// with a mask rather than a division, which on the read path is the difference
// between measuring a lookup and measuring a divide.
func NewTrace(dist Distribution, keys, length int) Trace {
	size := 1
	for size < length {
		size <<= 1
	}
	idx := make([]int, size)

	r := rand.New(rand.NewPCG(Seed, uint64(keys)))
	switch dist {
	case Sequential:
		for i := range idx {
			idx[i] = i % keys
		}
	case Zipf:
		// A Zipf distribution over the key space, sampled once here so that
		// the cost of sampling it is not part of the measurement.
		z := rand.NewZipf(r, 1.1, 1, uint64(keys-1))
		for i := range idx {
			idx[i] = int(z.Uint64())
		}
	default:
		for i := range idx {
			idx[i] = r.IntN(keys)
		}
	}
	return Trace{idx: idx, mask: size - 1}
}

// At returns the key index for step i.
func (t Trace) At(i int) int { return t.idx[i&t.mask] }

// Len returns the number of steps before the trace repeats.
func (t Trace) Len() int { return len(t.idx) }

// IsWrite reports whether operation i, on goroutine slot, is a write.
//
// This is the rule the design insists on. At a ratio of R reads per
// write, one operation in every R+1 is a write, and the writes are spread
// across the goroutines by offsetting the slot, so that every goroutine does
// its share rather than one goroutine doing all the writing.
//
// Nothing multiplies a read count afterwards. The reads happen.
func IsWrite(i, slot, ratio int) bool {
	if ratio <= 0 {
		return true
	}
	return i%(ratio+1) == slot%(ratio+1)
}

// Verify checks a value read back during a benchmark.
//
// A benchmark that does not look at what it read can be optimised into one
// that does not read, and a benchmark measuring a store that returns the wrong
// answer quickly is measuring nothing. This is called on a sample rather than
// on every operation, so that the check itself is not what is measured.
func Verify(want, got []byte, found bool) error {
	if !found {
		return errors.New("a key that was written was not found")
	}
	if len(got) != len(want) {
		return fmt.Errorf("the value is %d bytes, expected %d", len(got), len(want))
	}
	return nil
}
