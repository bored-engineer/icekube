package compactor

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// A batch holds at most 2 GiB per string column, so larger selections must be
// split without losing or reordering rows.
func TestSplitOnOverflow(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int64}}, nil)
	take := func(limit int) func([]int64) (arrow.RecordBatch, error) {
		return func(part []int64) (arrow.RecordBatch, error) {
			if len(part) > limit {
				return nil, fmt.Errorf("%w: binary output offset overflow", arrow.ErrInvalid)
			}
			b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
			defer b.Release()
			b.Field(0).(*array.Int64Builder).AppendValues(part, nil)
			return b.NewRecordBatch(), nil
		}
	}
	want := []int64{5, 3, 9, 1, 7, 2, 8}
	recs, err := splitOnOverflow(want, take(3))
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, rec := range recs {
		got = append(got, rec.Column(0).(*array.Int64).Int64Values()...)
	}
	if !slices.Equal(got, want) || len(recs) < 2 {
		t.Errorf("got %v in %d batches, want %v", got, len(recs), want)
	}

	if _, err := splitOnOverflow(want, take(0)); !errors.Is(err, arrow.ErrInvalid) {
		t.Errorf("a single row that does not fit: err = %v", err)
	}
	calls := 0
	_, err = splitOnOverflow(want, func([]int64) (arrow.RecordBatch, error) {
		calls++
		return nil, errors.New("storage unavailable")
	})
	if err == nil || calls != 1 {
		t.Errorf("other errors must not be retried: err = %v after %d calls", err, calls)
	}
}
