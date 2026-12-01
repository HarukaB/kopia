package object

import (
	"context"
	"sync"
)

// EnableReadahead makes the reader fetch up to numChunks chunks following the one being read
// in background goroutines, which speeds up sequential reads from high-latency storage
// at the cost of buffering up to numChunks additional chunks in memory.
//
// It has no effect on objects that consist of a single chunk or when numChunks is not positive.
// The caller must Close() the reader to stop the background goroutines.
func EnableReadahead(r Reader, numChunks int) {
	or, ok := r.(*objectReader)
	if !ok || numChunks <= 0 || len(or.seekTable) < 2 {
		return
	}

	ctx, cancel := context.WithCancel(or.ctx)

	or.readahead = &chunkReadahead{
		ctx:        ctx,
		cancel:     cancel,
		depth:      numChunks,
		chunkCount: len(or.seekTable),
		load:       or.loadChunk,
		pending:    map[int]*chunkFetch{},
	}
}

type chunkFetch struct {
	cancel context.CancelFunc
	done   chan struct{}

	// data and err are set before done is closed.
	data []byte
	err  error
}

// chunkReadahead fetches a sliding window of chunks concurrently.
// Its methods must be called from a single goroutine.
type chunkReadahead struct {
	ctx    context.Context //nolint:containedctx
	cancel context.CancelFunc

	depth      int
	chunkCount int
	load       func(ctx context.Context, index int) ([]byte, error)

	wg      sync.WaitGroup
	pending map[int]*chunkFetch
}

// get returns the data of the chunk at the given index and ensures that
// the following chunks are being fetched.
func (ra *chunkReadahead) get(index int) ([]byte, error) {
	last := min(index+ra.depth, ra.chunkCount-1)

	for i, f := range ra.pending {
		if i < index || i > last {
			f.cancel()
			delete(ra.pending, i)
		}
	}

	for i := index; i <= last; i++ {
		if _, ok := ra.pending[i]; !ok {
			ra.pending[i] = ra.start(i)
		}
	}

	f := ra.pending[index]
	delete(ra.pending, index)

	<-f.done
	f.cancel()

	return f.data, f.err
}

func (ra *chunkReadahead) start(index int) *chunkFetch {
	ctx, cancel := context.WithCancel(ra.ctx)

	f := &chunkFetch{
		cancel: cancel,
		done:   make(chan struct{}),
	}

	ra.wg.Go(func() {
		defer close(f.done)

		f.data, f.err = ra.load(ctx, index)
	})

	return f
}

// close cancels outstanding fetches and waits for their goroutines to exit.
func (ra *chunkReadahead) close() {
	ra.cancel()
	ra.wg.Wait()

	clear(ra.pending)
}
