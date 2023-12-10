package rcu

// AcquireToken keeps the read pin as a value so publishing a stack guard
// cannot make that guard escape. The caller must release
// the returned token exactly once, after copying the immutable result.
func (r *Ring[T]) AcquireToken() (*T, uint64) {
	for {
		tok := r.published.Load()
		if tok == 0 {
			return nil, 0
		}
		s := r.slot(tok & indexMask)
		if !s.announce() {
			continue
		}
		if r.published.Load() == tok {
			return s.value.Load(), tok
		}
		s.state.Add(dropGuard)
	}
}

// ReleaseToken completes one short-lived pin. Unlike a Guard, the token is
// intentionally a single-owner value; the Get path releases it exactly once.
func (r *Ring[T]) ReleaseToken(tok uint64) {
	if tok != 0 {
		r.slot(tok & indexMask).state.Add(dropGuard)
	}
}
