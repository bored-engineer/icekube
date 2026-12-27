package icebergstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go/table"
)

// Upload writes rows to a data file in the background, while the caller prepares more.
type Upload struct {
	recs chan arrow.RecordBatch
	done chan struct{}
	err  error // once done is closed
	stop func()
}

// StartUpload starts a data file for rows of the given schema, which is part of the stage once
// it is closed. A stage can only have one at a time.
func (s *Stage) StartUpload(ctx context.Context, schema *arrow.Schema) *Upload {
	ctx, cancel := context.WithCancelCause(ctx)
	timeout := s.store.commitTimeout
	u := &Upload{recs: make(chan arrow.RecordBatch), done: make(chan struct{}), stop: func() { cancel(nil) }}
	s.upload = u
	// Only the storage is timed: the rows may come from a slow cluster.
	timer := time.AfterFunc(timeout, func() { cancel(errStalled) })
	rows := func(yield func(arrow.RecordBatch, error) bool) {
		for {
			timer.Stop()
			select {
			case <-ctx.Done():
				yield(nil, context.Cause(ctx))
				return
			case rec, ok := <-u.recs:
				timer.Reset(timeout)
				if !ok {
					return
				}
				s.minTS = min(s.minTS, minTimestamp(rec))
				if !yield(rec, nil) { // which releases it
					return
				}
			}
		}
	}
	go func() {
		defer close(u.done)
		defer cancel(nil)
		defer timer.Stop()
		for df, err := range table.WriteRecords(ctx, s.tbl, schema, rows) {
			if err != nil {
				if stalled(ctx) != nil {
					// Not wrapped, since a deadline is taken for a cluster that does not respond.
					err = fmt.Errorf("%w for %v: %v", errStalled, timeout, err)
				}
				u.err = fmt.Errorf("stage rows for %v: %w", s.tbl.Identifier(), err)
				return
			}
			s.files = append(s.files, df)
		}
	}()
	return u
}

var errUploadEnded = errors.New("upload has ended")

// Add takes over rec. It waits until the rows before it are being written.
func (u *Upload) Add(rec arrow.RecordBatch) error {
	select {
	case u.recs <- rec:
		return nil
	case <-u.done:
		rec.Release()
		if u.err != nil {
			return u.err
		}
		return errUploadEnded
	}
}

// Close finishes the file, after which Add must not be called anymore.
func (u *Upload) Close() error {
	close(u.recs)
	<-u.done
	return u.err
}
