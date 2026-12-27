package icebergstore

import (
	"context"
	"fmt"
	"slices"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

// Bind keeps an operation on one incarnation of a table. It shares the
// original commit queue but never follows a drop and recreate by name.
func (s *Store) Bind(tbl *table.Table) *Store {
	bound := *s
	bound.cat = BindCatalog(s.cat, tbl)
	return &bound
}

// BindCatalog also protects Iceberg's internal transaction refreshes.
// Transactions include an atomic assert-table-uuid at catalog commit time.
func BindCatalog(cat catalog.Catalog, tbl *table.Table) catalog.Catalog {
	return &boundCatalog{
		Catalog: cat, ident: slices.Clone(tbl.Identifier()), uuid: tbl.Metadata().TableUUID(),
		resource: tbl.Properties()["icekube.gvr"], mode: tbl.Properties()["icekube.mode"], spec: tbl.Spec(),
	}
}

type boundCatalog struct {
	catalog.Catalog
	ident          table.Identifier
	uuid           [16]byte
	resource, mode string
	spec           iceberg.PartitionSpec
}

// Unwrap preserves optional catalog capabilities such as Iceberg views.
func (c *boundCatalog) Unwrap() catalog.Catalog { return c.Catalog }

func (c *boundCatalog) LoadTable(ctx context.Context, id table.Identifier) (*table.Table, error) {
	if !slices.Equal(id, c.ident) {
		return nil, fmt.Errorf("%w: expected table %v, got %v", ErrFenced, c.ident, id)
	}
	tbl, err := c.Catalog.LoadTable(ctx, id)
	if IsNotFound(err) {
		return nil, fmt.Errorf("%w: table %v disappeared", ErrFenced, id)
	}
	if err != nil {
		return nil, err
	}
	if !c.accepts(tbl) {
		return nil, fmt.Errorf("%w: identity or partitioning changed for %v", ErrFenced, id)
	}
	return table.New(id, tbl.Metadata(), tbl.MetadataLocation(), tbl.FS, c), nil
}

// accepts reports whether tbl is the same incarnation, with the same purpose and partitioning.
func (c *boundCatalog) accepts(tbl *table.Table) bool {
	props := tbl.Properties()
	return tbl.Metadata().TableUUID() == c.uuid && props["icekube.gvr"] == c.resource && props["icekube.mode"] == c.mode && tbl.Spec().Equals(c.spec)
}
