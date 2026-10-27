// Package observebench holds the cells of B-OB-01.
//
// criterion 21 is where instrumentation attaches. Candidate (a) is a
// wrapper in front of the store, which is what this library ships; candidate
// (b) is a hook interface inside the drivers with a no-op default. The
// design's selection criterion is the memory engine's get path with a
// nil hook, a no-op hook and a no-op wrapper, and it says that if the hook
// costs more than half a nanosecond or any allocation, drivers ship without
// hooks.
//
// # The stand-in, stated in advance
//
// The criterion names the memory engine's get path and these cells do not run
// it. Candidate (b) exists in the design, in the instrumentation attachment's candidate list
// and in no Go file, so the arm has to be written before it can be measured,
// and a hook field on memory.Config would ship candidate (b) before the
// measurement had decided whether it should. The arms are therefore prototypes
// in dev/apilab over the same plain map behind a mutex every other prototype
// there uses, which is what makes a difference between two arms a difference
// between the two attachments.
//
// The prototype isolates attachment costs. Inlining and escape decisions can differ in the production engine.
//
// # Two families, and what each is expected to settle
//
// The isolated family is a call and nothing else: the same method reached
// directly, reached after a nil check that fails, and reached through an
// interface. It is a difference this machine has some chance of resolving,
// because there is nothing else in the loop.
//
// The whole-get family is the same three attachments inside a complete read,
// which is what a caller pays and what the design writes the criterion
// on. Whole-read timings need a source-linked calibration before a small
// difference can establish an overhead verdict.
//
// Saying which of the two the criterion is computed from, and saying in advance
// that the second is expected to bound, is what turns a run that bounds rather
// than decides into a prediction met rather than a disappointment.
//
// # The half that is decidable either way
//
// Allocation counts need no timing calibration. Every cell reports them, and the criterion's
// allocation half is answered by counting whatever the timings do.
package observebench
