package null

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// Scheme is the connection-string scheme this store answers to.
const Scheme = "null"

// OpenDSN creates a store that keeps nothing.
//
// The whole of the grammar is "null://". There is no configuration, so there is
// nothing to put in a query string, and anything a caller writes there is
// refused by name rather than ignored: a program that turned its cache off by
// changing a connection string and misspelled a parameter it thought this store
// had should hear about it.
//
// A host or a path is refused for the same reason. "null://localhost" is a
// caller who has not noticed which scheme they are writing.
func OpenDSN(_ context.Context, u dsn.URL) (iqkvs.Store, error) {
	switch {
	case len(u.Hosts) > 0 && u.Hosts[0] != "":
		return nil, fmt.Errorf("%w: null: the store that keeps nothing has nothing to address, "+
			"and this string names %q", iqkvs.ErrInvalidArgument, u.Hosts[0])
	case u.Path != "" && u.Path != "/":
		return nil, fmt.Errorf("%w: null: the store that keeps nothing has no path, "+
			"and this string names one", iqkvs.ErrInvalidArgument)
	case u.User != "" || u.Password != "":
		return nil, fmt.Errorf("%w: null: the store that keeps nothing authenticates with nothing",
			iqkvs.ErrInvalidArgument)
	}
	// Nothing was read, so every parameter present is unknown, which is what
	// CheckUnused reports and what makes a misspelling an error here as it is
	// everywhere else.
	if err := u.Query.CheckUnused(); err != nil {
		return nil, err
	}
	return New(), nil
}

// DSNGrammar describes what a connection string for this store may contain,
// which is nothing.
//
// It is written by hand rather than generated, because there is no
// configuration struct to generate it from and a struct with no fields added
// for the generator's benefit would be a struct nobody uses. The emptiness is
// the point: a grammar with no parameters renders as a scheme and nothing else,
// which is exactly what this store accepts.
func DSNGrammar() dsn.Grammar {
	return dsn.Grammar{Schemes: []string{Scheme}}
}
