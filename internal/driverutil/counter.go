package driverutil

import (
	"strconv"

	"github.com/iqhive/iqkvs"
)

// ParseCounter reads the portable counter encoding.
//
// Canonical decimal text only. "007" and "+7" both parse as seven and neither
// would round-trip, so accepting them would mean a value that changes the first
// time it is incremented. A value that is not a counter is an error rather than
// a silent reset to zero, because a silent reset destroys data.
func ParseCounter(value []byte) (int64, error) {
	s := string(value)
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, iqkvs.ErrNotAnInteger
	}
	if strconv.FormatInt(n, 10) != s {
		return 0, iqkvs.ErrNotAnInteger
	}
	return n, nil
}

// AppendCounter writes a counter in the portable encoding.
func AppendCounter(dst []byte, v int64) []byte { return strconv.AppendInt(dst, v, 10) }

// FormatCounter renders a counter in the portable encoding.
func FormatCounter(v int64) []byte { return AppendCounter(nil, v) }

// AddChecked adds a delta, reporting overflow rather than wrapping.
//
// Wrapping would turn a very large counter into a very negative one, which is
// the sort of thing that is noticed a long time later.
func AddChecked(current, delta int64) (int64, error) {
	sum := current + delta
	if (current > 0 && delta > 0 && sum < 0) || (current < 0 && delta < 0 && sum >= 0) {
		return 0, iqkvs.ErrOverflow
	}
	return sum, nil
}
