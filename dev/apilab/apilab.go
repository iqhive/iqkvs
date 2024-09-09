// Package apilab holds side-by-side prototypes of the API decisions.
//
// Each criterion in the design proposes two or more shapes for
// part of the interface. Arguing about them produces opinions; implementing
// them over identical internals and measuring produces evidence. The internals
// here are a plain map behind a mutex, the same one for every alternative, so
// that a difference between two prototypes is a difference between the two
// interfaces and not between two implementations.
//
// What is measured is the cost the interface imposes: allocations forced on a
// caller who wanted none, copies made because the shape left no way to avoid
// one, and the calls a caller has to make to do an ordinary thing. What is not
// measured is which one reads better, which is a judgement and belongs in the
// decision.
//
// Every prototype directory carries a RESULT.md whose front matter feeds the
// optimisation register.
package apilab
