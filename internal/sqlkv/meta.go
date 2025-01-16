package sqlkv

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
)

// Meta is the meta table's one row.
type Meta struct {
	// SchemaVersion is the layout's version; this core writes and reads 1.
	SchemaVersion int64
	// StoreID is 16 random bytes, written once when the row was created.
	// Its first eight bytes are the store's tag.
	StoreID []byte
	// Layout names the layout, "row-per-key".
	Layout string
}

// ReadMeta reads the meta row through an executor, before the store exists,
// because the store's tag comes from it. The statement is the engine's
// StmtMeta, which returns schema_version, store_id and layout. An error is
// the caller's to wrap as an Open failure; a meta table with no row is
// ErrInvalidArgument, naming the table.
func ReadMeta(ctx context.Context, spec Spec, x Executor) (Meta, error) {
	if err := spec.validate(); err != nil {
		return Meta{}, err
	}
	table, err := Render(spec.Dialect(), spec.Names, spec.SQL)
	if err != nil {
		return Meta{}, err
	}
	r := table.Lookup(StmtMeta)
	if r == nil {
		return Meta{}, fmt.Errorf("%w: sqlkv: the engine supplies no statement for the meta row", iqkvs.ErrInvalidArgument)
	}
	c, err := x.Acquire(ctx, RoleRead)
	if err != nil {
		return Meta{}, wrapError(ctx, &spec, iqkvs.OpOpen, false, false, err)
	}
	c.SetContext(ctx)
	var m Meta
	st, err := c.Stmt(r)
	found := false
	if err == nil {
		found, err = one(st, func(st Stmt) {
			m.SchemaVersion = st.ColumnInt64(0)
			m.StoreID = st.ColumnBlob(1, nil)
			m.Layout = string(st.ColumnBlob(2, nil))
		})
	}
	c.Release(err)
	if err != nil {
		return Meta{}, wrapError(ctx, &spec, iqkvs.OpOpen, false, false, err)
	}
	if !found {
		return Meta{}, fmt.Errorf("%w: sqlkv: the table %s_meta has no row; provision it with the DDL",
			iqkvs.ErrInvalidArgument, spec.Names.Table)
	}
	return m, nil
}
