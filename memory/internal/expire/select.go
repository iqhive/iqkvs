package expire

// New returns a fresh sweeper of the named strategy, and reports whether the
// name is one this package has.
//
// It is the selection the package was built without. Every strategy here was
// implemented and tested, [NewAll] returned one of each so that the
// differential test could run them side by side, and nothing anywhere could ask
// for one by name. A store therefore ran whatever reclamation its table
// happened to implement, and three of the four strategies were reachable only
// from this package's own tests, which is the state criterion 14 has to
// leave before its benchmark can compare them.
//
// The names are the ones [Sweeper.Name] answers, so a strategy is asked for by
// the name it will appear under in a benchmark row, and [NewAll] is the
// register the two are checked against.
//
// It is a switch rather than a map from name to constructor, because such a map
// is either package-level mutable state or an allocation per store built, and
// this is called once per store.
func New(name string) (Sweeper, bool) {
	switch name {
	case "incremental":
		return NewIncremental(), true
	case "wheel":
		// The tick width is left at the wheel's own default rather than derived
		// from the caller's sweep interval or clock resolution. It decides how
		// late reclamation can be relative to a deadline and nothing about
		// correctness, so it is a column in the bake-off rather than something
		// to guess at here.
		return NewWheel(WheelConfig{}), true
	case "heap":
		return NewHeap(), true
	case "lazy":
		return NewLazy(), true
	default:
		return nil, false
	}
}

// Has reports whether the package has a strategy of this name.
//
// It is [New] without the construction, for a caller that wants to know whether
// a name is one of these before it is ready to build anything. Building one to
// find out would allocate a timing wheel to answer a question about a string.
func Has(name string) bool {
	_, ok := New(name)
	return ok
}

// Reclaims reports whether the named strategy ever reclaims an entry of its own
// accord.
//
// It answers by asking a fresh sweeper what it would do rather than by testing
// the name against a list, so a strategy added to [New] and forgotten here
// cannot come to be described wrongly. A sweeper that reports no next deadline
// when it has just been given one will never ask for a pass, which is exactly
// what [Lazy] documents about itself.
//
// A caller uses it to decide two things it must not get wrong: whether to start
// a goroutine whose only job is to wake a strategy, and whether the store it is
// describing really expires entries itself or only filters them on read.
//
// An unknown name reclaims, because a caller that has got as far as asking has
// a store to run and the reclamation it falls back to is the walk every table
// already does.
func Reclaims(name string) bool {
	sw, ok := New(name)
	if !ok {
		return true
	}
	// The key and the deadline are arbitrary and never escape: the sweeper is
	// discarded on the next line. What is being asked is whether holding a
	// deadline makes the strategy ask to be woken for it.
	sw.Record("k", 1)
	_, next := sw.Step(0, 0, nil)
	return next != 0
}
