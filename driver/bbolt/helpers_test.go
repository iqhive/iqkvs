package bbolt_test

import (
	"path/filepath"
	"strings"

	bolt "go.etcd.io/bbolt"
)

// boltTx is bbolt's transaction type, named once so the tests that reach through
// the escape hatch read as ordinary code.
type boltTx = bolt.Tx

// dsnPath writes a path as the path of a bbolt connection string: with
// forward slashes, and after the slash that ends the authority. On Windows a
// temporary directory begins with its drive, and appended to "bbolt://" as it
// stands the drive became the authority and the backslashes made the string
// something no URL parser accepts.
func dsnPath(path string) string {
	p := filepath.ToSlash(path)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}
