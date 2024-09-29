package sharded_test

import "errors"

// errorsAs is errors.As under a name the tests can pass a typed pointer to
// without importing errors in every file.
func errorsAs(err error, target any) bool { return errors.As(err, target) }
