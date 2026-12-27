package compactor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

type blockedCatalog struct{ catalog.Catalog }

func (blockedCatalog) LoadTable(ctx context.Context, _ table.Identifier) (*table.Table, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestCompactorBoundsCatalogWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := CompactTable(ctx, blockedCatalog{}, table.Identifier{"ns", "pods"}, Options{CommitTimeout: 10 * time.Millisecond})
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("catalog deadline not enforced: %v", err)
	}
}
