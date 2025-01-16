package sqlkv

// Instant is an operation's notion of now, in the form its clock strategy
// binds.
type Instant struct {
	// NowMS is the store's clock in Unix milliseconds, rounded down, so
	// that a liveness judgement is never later than real time and a key is
	// never served after its deadline.
	NowMS int64
	// Server says the engine's own clock judges, and @now is bound NULL:
	// ClockServerOffset with the system clock.
	Server bool
	// OffsetMicros is zero: @off is kept for statements that add it, and
	// no statement here does.
	OffsetMicros int64
}

// instant reads the store's clock for an operation. Under ClockBoundNow it
// is read once per operation, and a write reads it after the write lock is
// taken. Under ClockServerOffset with the system clock it reads nothing and
// the server's clock judges; with an injected clock, as in a test, that
// clock is bound as @now, exactly, because an offset from real time measured
// here and applied on the server would drift by the time between the two and
// round a deadline a millisecond late.
func (s *Store) instant() Instant {
	if s.spec.Clock == ClockServerOffset && s.sysClock {
		return Instant{Server: true}
	}
	return Instant{NowMS: s.clock.Now().UnixMilli()}
}

// bindClock binds the clock parameters: @now, NULL when the server judges,
// which the networked engines' statements read as COALESCE(@now, the
// server's clock).
func (s *Store) bindClock(st Stmt, at Instant) {
	switch {
	case at.Server:
		st.BindNull(ParamNow)
	default:
		st.BindInt64(ParamNow, at.NowMS)
	}
	st.BindInt64(ParamOff, at.OffsetMicros)
}
