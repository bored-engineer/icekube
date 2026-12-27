package runner

import (
	"context"
	"time"

	"github.com/bored-engineer/icekube/internal/batch"
	"github.com/bored-engineer/icekube/internal/encoder"
	icebergstore "github.com/bored-engineer/icekube/internal/iceberg"
)

// maxPieceBytes limits how many objects of a list are encoded at once. Several of these pieces
// make up a file.
const maxPieceBytes = 4 << 20

// listWriter stages listed objects. It encodes and uploads them in the background while more
// are read, so that the time for a list is that of its slowest part rather than the sum. Only a
// few pieces are in memory as objects at any time.
type listWriter struct {
	ctx       context.Context
	enc       *encoder.BatchEncoder // only used by the background while pieces is open
	stage     *icebergstore.Stage
	cluster   string
	syncedAt  time.Time
	fileBytes int64

	events []batch.Event
	size   int64
	pieces chan listPiece // nil without background
	done   chan struct{}
	err    error // of the background, once done is closed
	stop   context.CancelFunc
}

type listPiece struct {
	events []batch.Event
	size   int64
}

func newListWriter(ctx context.Context, enc *encoder.BatchEncoder, stage *icebergstore.Stage, cluster string, syncedAt time.Time, fileBytes int64) *listWriter {
	ctx, stop := context.WithCancel(ctx)
	return &listWriter{ctx: ctx, stop: stop, enc: enc, stage: stage, cluster: cluster, syncedAt: syncedAt, fileBytes: fileBytes}
}

func (w *listWriter) add(ev batch.Event) error {
	w.events = append(w.events, ev)
	w.size += int64(len(ev.Raw) + len(ev.UID) + len(ev.ResourceVersion) + 64)
	if w.size >= min(maxPieceBytes, w.fileBytes) {
		return w.send()
	}
	return nil
}

func (w *listWriter) send() error {
	if len(w.events) == 0 {
		return nil
	}
	if w.pieces == nil {
		w.pieces, w.done = make(chan listPiece), make(chan struct{})
		go func() {
			defer close(w.done)
			w.err = w.write(w.pieces)
		}()
	}
	select {
	case w.pieces <- listPiece{w.events, w.size}:
		w.events, w.size = make([]batch.Event, 0, len(w.events)), 0
		return nil
	case <-w.done:
		return w.err
	}
}

func (w *listWriter) write(pieces <-chan listPiece) error {
	var (
		upload *icebergstore.Upload // canceled by Stage.Abort if there is an error
		size   int64
	)
	for piece := range pieces {
		if err := w.ctx.Err(); err != nil {
			return err
		}
		rec, err := w.enc.Encode(w.cluster, w.syncedAt, piece.events)
		if err != nil {
			return err
		}
		if upload == nil {
			upload = w.stage.StartUpload(w.ctx, rec.Schema())
		}
		if err := upload.Add(rec); err != nil {
			return err
		}
		if size += piece.size; size >= w.fileBytes {
			if err := upload.Close(); err != nil {
				return err
			}
			upload, size = nil, 0
		}
	}
	if upload != nil {
		return upload.Close()
	}
	return nil
}

// flush waits until all objects are staged. The encoder can be used until the next add.
func (w *listWriter) flush() error {
	if err := w.send(); err != nil {
		return err
	}
	if w.pieces == nil {
		return nil
	}
	close(w.pieces)
	<-w.done
	w.pieces = nil
	return w.err
}

// close stops the background if there was an error elsewhere. It must be called before the
// stage is aborted.
func (w *listWriter) close() {
	w.stop()
	if w.pieces != nil {
		close(w.pieces)
		<-w.done
		w.pieces = nil
	}
}
