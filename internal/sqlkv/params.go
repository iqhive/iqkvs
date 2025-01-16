package sqlkv

// Param names a statement parameter. In slot SQL a parameter is written
// @name, and the renderer turns each into the engine's numbered placeholder.
//
// The list is closed: a parameter name the renderer does not know is refused,
// so a misspelt @kye fails at construction rather than binding nothing. An
// addition here is an integrator's change, because every group binds through
// these names.
type Param uint8

// The parameters, with the name each is written as in slot SQL.
const (
	// ParamKey is "k", the key, bound as bytes.
	ParamKey Param = iota + 1
	// ParamValue is "v", the value, bound as bytes; nil binds empty, never
	// NULL.
	ParamValue
	// ParamLife is "life", the key's life.
	ParamLife
	// ParamVer is "ver", the key's write counter.
	ParamVer
	// ParamTTL is "ttl", an expiry in milliseconds, rounded up.
	ParamTTL
	// ParamNow is "now", the store's clock in Unix milliseconds (SQLite).
	ParamNow
	// ParamOff is "off", the test clock's offset from real time in
	// microseconds; zero in production (PostgreSQL).
	ParamOff
	// ParamOld is "old", the expected value of a value compare-and-swap.
	ParamOld
	// ParamDelta is "delta", an increment.
	ParamDelta
	// ParamExpMode is "expmode", an [ExpMode].
	ParamExpMode
	// ParamLimit is "limit", a row bound.
	ParamLimit
	// ParamAfter is "after", the last key of the previous page.
	ParamAfter
	// ParamLo is "lo", an inclusive lower key bound.
	ParamLo
	// ParamHi is "hi", an exclusive upper key bound.
	ParamHi
	// ParamBytes is "bytes", a byte budget.
	ParamBytes
	// ParamGrace is "grace", the sweep's grace in milliseconds.
	ParamGrace
	// ParamKeys is "keys", an array of keys (PostgreSQL).
	ParamKeys
	// ParamValues is "values", an array of values (PostgreSQL).
	ParamValues
	// ParamTTLs is "ttls", an array of expiries in milliseconds, 0 meaning
	// none (PostgreSQL).
	ParamTTLs
	// ParamLives is "lives", an array of lives (PostgreSQL).
	ParamLives

	// paramCount is one past the last parameter.
	paramCount
)

// String returns the parameter's name in slot SQL, without the @.
func (p Param) String() string {
	switch p {
	case ParamKey:
		return "k"
	case ParamValue:
		return "v"
	case ParamLife:
		return "life"
	case ParamVer:
		return "ver"
	case ParamTTL:
		return "ttl"
	case ParamNow:
		return "now"
	case ParamOff:
		return "off"
	case ParamOld:
		return "old"
	case ParamDelta:
		return "delta"
	case ParamExpMode:
		return "expmode"
	case ParamLimit:
		return "limit"
	case ParamAfter:
		return "after"
	case ParamLo:
		return "lo"
	case ParamHi:
		return "hi"
	case ParamBytes:
		return "bytes"
	case ParamGrace:
		return "grace"
	case ParamKeys:
		return "keys"
	case ParamValues:
		return "values"
	case ParamTTLs:
		return "ttls"
	case ParamLives:
		return "lives"
	default:
		return ""
	}
}

// paramByName finds a parameter by its slot-SQL name. It is a loop over the
// closed set rather than a map, because the restriction on mutable package state forbids package-level
// state and the renderer runs once per store.
func paramByName(name string) (Param, bool) {
	for p := ParamKey; p < paramCount; p++ {
		if p.String() == name {
			return p, true
		}
	}
	return 0, false
}

// Params returns every parameter, in order, for a tool or test that needs
// the closed set.
func Params() []Param {
	out := make([]Param, 0, int(paramCount)-1)
	for p := ParamKey; p < paramCount; p++ {
		out = append(out, p)
	}
	return out
}

// ExpMode tells a statement what to do with a row's deadline, bound as
// @expmode, so that one statement serves a write with an expiry, one
// without, and one that keeps what the row had.
type ExpMode int64

// The expiry modes.
const (
	// ExpPersistent writes no deadline.
	ExpPersistent ExpMode = 0
	// ExpTTL writes now plus @ttl.
	ExpTTL ExpMode = 1
	// ExpPreserve keeps the row's deadline, for WriteOptions.PreserveTTL.
	ExpPreserve ExpMode = 2
)
