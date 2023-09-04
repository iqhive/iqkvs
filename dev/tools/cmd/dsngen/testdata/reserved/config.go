// Package reserved is a fixture whose configuration claims a parameter the
// registry already owns. It exists to be rejected.
package reserved

import "time"

//dsn:generate scheme=reserved
type Config struct {
	Timeout time.Duration `dsn:"timeout"`
}
