package object

import (
	"context"
	cryptorand "crypto/rand"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/repo/content"
)

// trackingContentReader records the maximum number of concurrent GetContent calls
// and optionally fails or blocks them.
type trackingContentReader struct {
	contentReader

	active        atomic.Int32
	maxActive     atomic.Int32
	getContentErr atomic.Pointer[error]

	blockOnce sync.Once
	blocked   chan struct{} // closed when the first GetContent starts, when non-nil
	unblock   chan struct{} // when non-nil, GetContent waits for it to be closed or for ctx
}

func (r *trackingContentReader) GetContent(ctx context.Context, contentID content.ID) ([]byte, error) {
	n := r.active.Add(1)
	defer r.active.Add(-1)

	for {
		cur := r.maxActive.Load()
		if n <= cur || r.maxActive.CompareAndSwap(cur, n) {
			break
		}
	}

	if r.unblock != nil {
		r.blockOnce.Do(func() { close(r.blocked) })

		select {
		case <-r.unblock:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if err := r.getContentErr.Load(); err != nil {
		return nil, *err
	}

	return r.contentReader.GetContent(ctx, contentID)
}

func writeRandomObject(t *testing.T, om *Manager, size int) (ID, []byte) {
	t.Helper()

	data := make([]byte, size)
	_, err := cryptorand.Read(data)
	require.NoError(t, err)

	w := om.NewWriter(testlogging.Context(t), WriterOptions{})
	defer w.Close() //nolint:errcheck

	_, err = w.Write(data)
	require.NoError(t, err)

	oid, err := w.Result()
	require.NoError(t, err)

	return oid, data
}

func TestReadahead_sequentialRead(t *testing.T) {
	ctx := testlogging.Context(t)
	_, fcm, om := setupTest(t, nil)

	// 10 chunks with the FIXED-1M splitter
	oid, data := writeRandomObject(t, om, 10<<20)

	for _, depth := range []int{0, 1, 4, 100} {
		tcr := &trackingContentReader{contentReader: fcm}

		r, err := Open(ctx, tcr, oid)
		require.NoError(t, err)

		EnableReadahead(r, depth)

		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, data, got)
		require.NoError(t, r.Close())

		require.LessOrEqual(t, int(tcr.maxActive.Load()), depth+1)
	}
}

func TestReadahead_seek(t *testing.T) {
	ctx := testlogging.Context(t)
	_, fcm, om := setupTest(t, nil)

	oid, data := writeRandomObject(t, om, 10<<20)

	r, err := Open(ctx, fcm, oid)
	require.NoError(t, err)

	defer r.Close() //nolint:errcheck

	EnableReadahead(r, 3)

	buf := make([]byte, 1500000)

	for _, off := range []int64{7<<20 + 5, 0, 9<<20 + 100, 3 << 20, 3<<20 + 17, 1 << 20} {
		pos, err := r.Seek(off, io.SeekStart)
		require.NoError(t, err)
		require.Equal(t, off, pos)

		want := data[off:min(off+int64(len(buf)), int64(len(data)))]

		n, err := io.ReadFull(r, buf[:len(want)])
		require.NoError(t, err)
		require.Equal(t, want, buf[:n])
	}
}

func TestReadahead_singleChunkObject(t *testing.T) {
	ctx := testlogging.Context(t)
	_, fcm, om := setupTest(t, nil)

	oid, data := writeRandomObject(t, om, 1000)

	r, err := Open(ctx, fcm, oid)
	require.NoError(t, err)

	EnableReadahead(r, 4)

	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, got)
	require.NoError(t, r.Close())
}

func TestReadahead_readError(t *testing.T) {
	ctx := testlogging.Context(t)
	_, fcm, om := setupTest(t, nil)

	oid, _ := writeRandomObject(t, om, 10<<20)

	tcr := &trackingContentReader{contentReader: fcm}

	r, err := Open(ctx, tcr, oid)
	require.NoError(t, err)

	defer r.Close() //nolint:errcheck

	EnableReadahead(r, 4)

	tcr.getContentErr.Store(&errSomeError)

	_, err = io.ReadAll(r)
	require.ErrorIs(t, err, errSomeError)
}

func TestReadahead_contextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(testlogging.Context(t))
	defer cancel()

	_, fcm, om := setupTest(t, nil)

	oid, _ := writeRandomObject(t, om, 10<<20)

	tcr := &trackingContentReader{contentReader: fcm}

	r, err := Open(ctx, tcr, oid)
	require.NoError(t, err)

	EnableReadahead(r, 4)

	// subsequent GetContent calls block until the context is canceled
	tcr.blocked = make(chan struct{})
	tcr.unblock = make(chan struct{})

	readDone := make(chan error, 1)

	go func() {
		_, err := r.Read(make([]byte, 10))
		readDone <- err
	}()

	<-tcr.blocked
	cancel()

	require.ErrorIs(t, <-readDone, context.Canceled)

	require.NoError(t, r.Close())
	require.Zero(t, tcr.active.Load())
}
