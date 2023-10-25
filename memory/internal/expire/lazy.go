package expire

// Lazy records nothing and reclaims nothing.
//
// Expiry is enforced on read, as it is under every other strategy, so a store
// running this one is as correct as any of them: an expired key is invisible
// from the instant it expires. What it gives up is the memory, which is held
// until the key is next written or the table is cleared.
//
// It exists for two reasons. It is the floor the other three have to beat, and
// a strategy that cannot beat doing nothing has no business shipping. And it is
// a legitimate configuration in its own right, for a store whose keys are
// overwritten far more often than they expire: there, the deadline bookkeeping
// on the write path is pure overhead, since the rewrite reclaims the memory
// before any sweeper would have got to it.
//
// It has no state, so it costs nothing to hold and is safe to share.
type Lazy struct{}

// NewLazy returns the do-nothing sweeper.
func NewLazy() Lazy { return Lazy{} }

// Name identifies the strategy.
func (Lazy) Name() string { return "lazy" }

// Record discards the deadline, which is the whole point of this strategy.
func (Lazy) Record(string, int64) {}

// Forget does nothing, since nothing was remembered.
func (Lazy) Forget(string) {}

// Step reclaims nothing and reports no next deadline, so a caller driving this
// sweeper on a timer stops driving it.
func (Lazy) Step(int64, int, func(key string) bool) (int, int64) { return 0, 0 }

// Reset does nothing, since there is no state to return to.
func (Lazy) Reset() {}
