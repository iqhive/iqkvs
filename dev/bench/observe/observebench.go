// Package observebench holds the cells of B-OB-01.
//
// Criterion 21 asks what instrumentation adds to a read. The driver hook and
// wrapper run over the same map-backed store in dev/apilab. This keeps the
// comparison independent of driver selection and avoids adding an unmeasured
// hook to the public memory.Config.
//
// Inlining and escape decisions can differ in the production memory engine.
// These cells isolate attachment costs for the prototype only.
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
