// Package wrappers holds the gate every wrapper constructor in the repository
// has to pass.
//
// A wrapper builds its descriptor from the store it wraps, and the default,
// which is what a wrapper does unless its author decides otherwise, is to
// forward every capability the inner store advertises whether or not the
// wrapper has a method for it. The line every wrapper here writes,
//
//	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)
//
// removes what the descriptor does not advertise and cannot supply what the
// wrapper never implemented, so it is necessary and not sufficient, and an
// author who has written it believes the job is done. The consistency check
// in the root module finds the difference, and only in a store somebody runs
// it over.
//
// The gate is two pieces because it has to be. The enumerating half is a rule
// in kvtest that reads the repository's source and reports every exported
// function that takes a store first and returns something with a descriptor
// first, so that a wrapper nobody listed is still found; it reads files rather
// than importing packages, which is how it sees a wrapper in a module nothing
// requires yet. The running half is one table here, with a row for every
// constructor that rule reports, and each row is built over more than one
// inner store and held to the consistency check and to the whole conformance
// suite, without the option that suppresses precisely this error.
//
// It is in the development module because a test can call only a constructor
// its own module requires, and every wrapper this repository adds in a module
// of its own could not otherwise be reached: the root may never import a
// nested module, and this module may import all of them. A new wrapper
// module therefore pays a require line in this module's go.mod beside the use
// line it pays in go.work, and a row here in the commit that adds its
// constructor, because a wrapper whose author forgot to add a row is exactly
// the one this gate exists to catch.
package wrappers
