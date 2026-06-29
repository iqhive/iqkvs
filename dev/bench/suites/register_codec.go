package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers B-CD-01, the measurement criterion 6 is decided
// from: what a codec interface costs per operation when a caller reuses a
// buffer, for the two shapes the criterion names.
//
// The identifier resolved to nothing until now, and coverage_test.go carried it
// with the reason that no cell put a value transformer in front of a store. The
// row leaves in the same commit as this registration, because a row left behind
// would go on excusing a citation that no longer needs excusing.
//
// The ordering was not a preference. The criterion names three encodings, two
// of which are third-party and therefore modules of their own, and the
// development module is the only one that may import them: a suite registered
// before those modules existed would have claimed the identifier while
// computing one arm of the three. The cells are in a package of their own for
// the same reason the driver suites' are, so that the memory sweeps go on
// linking no encoder.

// The sweep, as the registration needs it counted.
//
// Three encodings, two value sizes, and the two shapes of the criterion.
// The multiplication is written out because a codec suite looks cheap and
// multiplies quickly: a second value type would make it twenty-four.
const (
	codecEncodings = 3
	codecSizes     = 2
	codecShapes    = 2
)

// codecCells is how many cells the match selects.
func codecCells() int { return codecEncodings * codecSizes * codecShapes }

func registerCodec() {
	register(Suite{
		Name: "codec",
		Description: "what a codec interface costs per operation when a caller reuses a buffer: the append shape " +
			"this repository ships against the same library's marshal shape reached through codec.FromMarshaler, " +
			"over JSON, msgpack and protobuf at 100 B and 10 KiB; the value is one string of the size named, so " +
			"that the difference measured is the interface's rather than the encoder's walk over a value, and " +
			"decoding is absent because a decode has no buffer a caller can lend",
		Package:   codecsPkg,
		Match:     "^BenchmarkCodecEncode$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     codecCells(),
		Criteria: []int{
			6,
		},
		// criterion 6 is allocations per operation with buffer reuse for
		// JSON, msgpack and protobuf at 100 B and 10 KiB, and it is computed
		// from these cells and no others: every arm of it is here, each cell
		// reports its allocations, and nothing else in the repository puts the
		// two shapes side by side. So this suite lists the identifier.
		Provides: []string{"B-CD-01"},
		// No shapes. Every cell prepares one value and one buffer and counts
		// its iterations with b.Loop, so each is charged the guarded execution
		// and the ordinary setup allowance, which is what an encoding of ten
		// kilobytes into a slice fits inside many times over.
	})
}

// codecsPkg is the package holding the cells, relative to the development
// module. It is its own package so that the two codec modules it imports are
// linked by the codec suite alone.
const codecsPkg = "./bench/codecs"
