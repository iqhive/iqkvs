package main

import (
	"errors"
	"fmt"
)

// The incumbent's callers test a miss with apierror.Is404Error, which is
// GetErrorCode(err) == 404. apierror is a private module CI cannot fetch, so
// this file is the two lines of it this call site depends on, written out.
//
// It is not a simplification that flatters the migration. apierror's
// GetErrorCode reaches 404 through an *APIError found by errors.As, and
// *APIError exposes the code through StatusHTTP() int. That method set is
// exactly what legacy.IsIncumbentMiss looks for and exactly what this file
// declares, so the mechanism under test here is the real one.

// apiError stands in for *apierror.APIError.
type apiError struct {
	code    int
	field   string
	message string
}

func (e *apiError) Error() string { return fmt.Sprintf("%s: %s (%d)", e.field, e.message, e.code) }

// StatusHTTP returns the HTTP status code for the error, as apierror's own
// does, including its zero-means-500 rule.
func (e *apiError) StatusHTTP() int {
	if e == nil || e.code == 0 {
		return 500
	}
	return e.code
}

// is404 is apierror.Is404Error.
func is404(err error) bool {
	if err == nil {
		return false
	}
	var coded interface{ StatusHTTP() int }
	if errors.As(err, &coded) {
		return coded.StatusHTTP() == 404
	}
	return false
}

// notFound is the error the incumbent's memory backend returned for a miss,
// from storage_memory.go:50.
func notFound() error {
	return &apiError{code: 404, field: "KVSMemory", message: "not found"}
}
