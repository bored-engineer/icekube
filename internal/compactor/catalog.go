package compactor

import (
	"context"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

// Bind transactions to the same deadlines as explicit catalog requests.
// Long scans and multi-day catch-up do not share one countdown.
type deadlineCatalog struct {
	catalog.Catalog
	timeout time.Duration
}

func (c deadlineCatalog) LoadTable(ctx context.Context, id table.Identifier) (*table.Table, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	t, err := c.Catalog.LoadTable(ctx, id)
	if err != nil {
		return nil, err
	}
	return table.New(id, t.Metadata(), t.MetadataLocation(), t.FS, c), nil
}

func (c deadlineCatalog) CommitTable(ctx context.Context, id table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.Catalog.CommitTable(ctx, id, reqs, updates)
}
