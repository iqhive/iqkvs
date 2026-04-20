package sqlite

import (
	"context"
	"errors"
	"strconv"
	"sync"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// CounterFallbacks reads the core's count of Increments its guarded
// statement refused, for the shared suite's differential.
func CounterFallbacks(s *Store) int64 { return s.core.CounterFallbacks() }

// Statements returns every statement the store renders, for the shared
// suite's plan check.
func Statements(s *Store) sqlkv.Table { return s.core.Table() }

// ConnectionPragmas holds the writer and every reader the store may open at
// once, opening those it has not opened yet, and reads back on each the
// pragmas configure sets, keyed "writer.<pragma>" and "reader<n>.<pragma>",
// for the shared suite's item 10. Every connection is released before it
// returns.
func ConnectionPragmas(ctx context.Context, s *Store) (map[string]string, error) {
	x := s.native
	out := map[string]string{}
	var held []sqlkv.Conn
	defer func() {
		for _, c := range held {
			c.Release(nil)
		}
	}()
	read := func(name string, c sqlkv.Conn) error {
		conn := c.(*nconn).conn
		for _, p := range []struct {
			name string
			id   internalSQL
		}{
			{"synchronous", sqlGetSynchronousID},
			{"journal_size_limit", sqlGetJournalSizeLimitID},
			{"trusted_schema", sqlGetTrustedSchemaID},
			{"query_only", sqlGetQueryOnlyID},
			{"busy_timeout", sqlGetBusyTimeoutID},
			{"journal_mode", sqlGetJournalModeID},
		} {
			v, err := p.id.text(conn)
			if err != nil {
				return errors.Join(errors.New("reading "+p.name+" on "+name), err)
			}
			out[name+"."+p.name] = v
		}
		return nil
	}
	w, err := x.Acquire(ctx, sqlkv.RoleWrite)
	if err != nil {
		return nil, err
	}
	held = append(held, w)
	if err := read("writer", w); err != nil {
		return nil, err
	}
	for i := range x.cfg.maxReaders {
		r, err := x.Acquire(ctx, sqlkv.RoleRead)
		if err != nil {
			return nil, err
		}
		held = append(held, r)
		if err := read("reader"+strconv.Itoa(i), r); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// SpecFor is the spec the store builds over cfg, for the shared suite's
// check that the fake's SQLite variant runs what ships.
func SpecFor(cfg Config) sqlkv.Spec { return spec(cfg.normalise()) }

// OpenWithVFS opens a store over a file as Open does, with every connection
// opening the file through the named VFS, for a test that injects a fault
// below SQLite.
func OpenWithVFS(ctx context.Context, cfg Config, vfs string) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	tgt, err := openFile(cfg)
	if err != nil {
		return nil, err
	}
	tgt.uri += "&vfs=" + uriEscape(vfs)
	tgt.release = sync.OnceFunc(tgt.release)
	s, err := open(ctx, cfg, tgt, spec(cfg))
	if err != nil {
		tgt.release()
		return nil, err
	}
	return s, nil
}
