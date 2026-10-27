package suites

import "github.com/iqhive/iqkvs/dev/bench/harness"

// This file registers the hash suite, B-MEM-01, which criterion 3 is
// decided from. It is a file of its own rather than a case in registry.go so
// that the component suites can be added without every agent building one
// editing the same registration block.
//
// Binary size is named in the design for this criterion and no
// cell measures it, because a benchmark cannot see the size of the binary it
// is running in. It is taken instead from the symbol table of the compiled
// benchmark, which holds every candidate: from the development module,
// `go test -c -o /tmp/cells.test ./bench/cells` and then
// `go tool nm -size -sort size /tmp/cells.test | grep 'iqkvs/internal/hash\.'`
// lists the code size of each hasher's symbols, and the sum for a candidate is
// what choosing it would cost or save. That is a static measurement, so it is
// taken once per toolchain rather than per run, and it is recorded in the
// decision beside the cells rather than in a results directory.
//
// The suite requires one run on refbox-amd64. Architecture belongs in the
// environment manifest rather than in cell names, because the same cells can
// run on another target and their results must remain attributable to it.
// A run on another target needs its own manifest and does not change the
// required target for this suite.
//
// A copied-source runtime memhash could provide a platform-specific comparison.
// No such candidate is built. internal/hash holds no such file, no build tag
// selects one, and the sweep has the four candidates the cells file lists. It
// is recorded here as not built rather than left to be inferred from its
// absence, because the hash encoding says the copy can never be a default, so its
// number would say what the default costs against the fastest thing possible
// and nothing else, and the record should say that number is missing rather
// than that it was never asked for. When the copy is built it joins the cells
// file's candidate list in a file compiled under its tag, hashCandidates here
// moves to five, and the suite registers the tag, as the unsafe suite
// registers its own.
//
// The IQHash candidate is a port of github.com/iqhive/iqhash v1.0.2.
// Rows labelled hasher=xxh3 and hasher=iqhash measure different code and must
// not be combined as samples of one implementation. Keep the source revision
// with results so comparisons identify the implementation actually measured.
//
// The criterion's int64 half is ranked between two of the four candidates,
// on the two structures of memory/generic, and no other store or hasher is
// in it. The generic store is the only store that takes an int64 key, and it
// hashes a K only through an entry point that takes a K, which hash/maphash's
// comparable hashing has for any K and the splitmix64 finaliser has for a
// builtin integer; it refuses the two published byte hashes, iqhash and
// wyhash, by type, because their only entry points read bytes and it never
// renders a K as bytes. The byte stores take a string and nothing else. So
// there is no store an int64 reaches iqhash or wyhash through, and a row that
// ranked them on an int64 would be a number for a store that does not exist.
// Integer-to-byte encoding is excluded because no store takes that route,
// so those hash costs would have no store-latency row to pair with.
// A caller who encodes an integer into eight bytes and hands it to a byte store
// hashes an eight-byte string, and the klen=8 rows are where that is ranked.
// They hash the padded corpus, which is
// a decimal index with a constant tail and not an encoded integer, so they
// say what an eight-byte key costs and not how a byte hash spreads dense
// integers, and the record should cite them as the former only.
//
// Both generic structures are map tables. A Go map hashes the key again for
// itself, so on them the hash the store computes chooses the shard and reaches
// nothing else, exactly as on the string sweep's two controls, and what a
// hasher changes on an int64 is its own cost and how evenly it fills the
// shards. That is all any store lets a hasher change on an integer key, since
// no table that indexes by the store's hash holds a K, and it is what the
// int64 half of the criterion ranks the two candidates on. Each int64 cell
// checks from the inside that its store reports the hasher the cell is named
// for, and a test in the cells file holds the integer route every int64 cell
// hashes by to the function the store runs.
//
// Every cell runs on one goroutine, so nothing here names harness.MaxProcs.
// The hash is computed on the goroutine that reads, and a second reader would
// add contention in the table to a number that is meant to be the hash's.

// The sweep sizes of the hash suite, each the length of a list in the cells
// package's hash file, which TestHashSuiteCountsItsCells there holds this file
// to: the candidate hashers, and how many of them a store hashes an int64
// through; the key lengths the per-hash and end-to-end cells sweep on string
// keys; the byte engines the string end-to-end sweep runs, which are the six
// whose tables index by the hash and the two shipped defaults; the generic
// stores the int64 end-to-end sweep runs, which are the two structures that
// package offers; and the string corpora the distribution and isolation cells
// hash, which are the padded key set at each of the key lengths and a hex
// identifier, with the integer corpus beside them for the hashers a store
// hashes an int64 through. The engine counts are literals rather than counts
// over the engines package because which engines consume the hash is a fact
// about their tables the cells file states and this package cannot see, and
// no sweep in the engines package names a generic store.
const (
	hashCandidates    = 4
	hashIntHashers    = 2
	hashKeyLengths    = 4
	hashGetEngines    = 8
	hashIntEngines    = 2
	hashStringCorpora = hashKeyLengths + 1
)

func registerHash() {
	register(Suite{
		Name: "hash",
		Description: "the hash function: ns per hash by key length, end-to-end reads on string keys through the byte " +
			"engines whose tables index by the hash with the two shipped defaults as controls and on int64 keys " +
			"through the two generic stores for the two hashers they accept, distribution over the bits each " +
			"consumer reads at every key length the reads use and on int64, and seed isolation; the two byte hashes " +
			"are not ranked on int64 because no store hashes one through them, binary size is taken from the symbol " +
			"table, not by a cell, the architecture is the manifest's and the record needs a run on refbox-amd64 " +
			"alone, and the copied-source memhash is not built, as register_hash.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkHash(Function|Get|Distribution|SeedIsolation)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The per-hash cells at each key length, and on an int64 for the
		// hashers a store hashes one through; the end-to-end cells over
		// hashers, byte engines and key lengths, and over those hashers and
		// the generic stores on an int64; and the distribution and isolation
		// cells over hashers and the string corpora, and over those hashers
		// and the integer corpus.
		Cells: hashCandidates*hashKeyLengths + hashIntHashers +
			hashCandidates*hashGetEngines*hashKeyLengths + hashIntHashers*hashIntEngines +
			2*(hashCandidates*hashStringCorpora+hashIntHashers),
		Criteria: []int{
			3,
		},
		// the hash encoding's criterion is the lowest end-to-end median read latency
		// per engine with an acceptable chi-squared distribution, on 8, 16,
		// 64 and 250-byte keys and on int64. The end-to-end cells and the
		// distribution cells are both here, and the criterion is computed
		// from the two together, so this is the one suite that lists the
		// identifier. The median the criterion names is the median across
		// the suite's samples of each cell's mean, which is what the summary
		// records for every cell; no cell reports a per-operation
		// percentile. The distribution cells hash the padded key set, which
		// is what the string end-to-end cells read, at each of those four
		// lengths, and the integer corpus, which is what the int64 cells
		// read, for each hasher those cells run, so every latency row has
		// the distribution row it is paired with and no distribution row is
		// without a latency row.
		//
		// The int64 half is ranked between two of the four candidates on the
		// two generic stores, and the top of this file says why that is the
		// whole of it: no other store takes an int64, and the generic store
		// refuses the two byte hashes for a K. The record therefore ranks
		// the four candidates on string keys and two of them on int64, and
		// a default chosen for the byte stores from the first is a separate
		// decision from a default chosen for the generic store from the
		// second.
		//
		// The end-to-end sweep does not run every map-class engine. The hash
		// reaches the probe on six kinds, the two swiss tables, the trie, the
		// cache-line table, the seqlock table and the arena-indexed table,
		// and those are where a hasher can be ranked, because a hash that
		// clusters lengthens their probes. On the other nine the table is a
		// Go map or sync.Map that hashes the key again for itself, so the
		// hash the store computed chose the shard and reached nothing else,
		// and what a hasher changes there is its own cost, which the per-hash
		// cells report, and how evenly it fills the shards, which the shard
		// family of the distribution cells reports; nine columns of those two
		// numbers would be the same two numbers nine times. The two shipped
		// defaults are kept from the nine as controls, so that the record can
		// say what the choice does to the read a caller actually gets. That
		// takes the sweep from fifteen engines to eight, which is what keeps
		// this suite's share of the campaign in proportion to what it
		// decides. The unsharded copy-on-write engine goes with the nine, and
		// the evicting engine is left out because ranking it needs the cache
		// suite's bound and policy.
		//
		// The end-to-end sweep runs at the smaller of the two key counts the
		// ratio sweeps use. The arena-indexed table clones its whole index
		// for every key added, by its single write and by its atomic batch
		// alike, so at the larger count its population alone would outrun
		// the setup budget and one of the six probed engines would fail every
		// cell; the cells file says what the smaller count keeps and what it
		// gives up.
		//
		// Every cell whose result depends on the shard count carries it in
		// its name: the distribution and isolation cells bin over it, and the
		// end-to-end cells configure their stores with it rather than taking
		// the memory package's default, so the number in a read's name is
		// the number the store ran at and can be lined up with a distribution
		// binned at the same. The one exception is the trie, which has no
		// partitions: the memory package accepts a shard count for it and the
		// table reports one, so its end-to-end cells neither pass a count nor
		// name one, and the cells file keeps the list of such kinds beside
		// the reason. The count is the value a caller who configures nothing
		// gets today, restated in the cells file because the package does not
		// export it.
		Provides: []string{"B-MEM-01"},
	})
}
