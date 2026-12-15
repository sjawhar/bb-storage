package local_test

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/blobstore/slicing"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

// writersInLock is how many calls may wait in lock.Lock() at once:
// one that waits for the readers in progress, and the next one, which
// takes the lock the moment the first releases it.
const writersInLock = 2

// waitForWritersInLock returns once n calls of flatBlobAccess wait in
// lock.Lock(), as their stacks show. It reports with t.Error, so that
// it may run outside the test's goroutine. It gives up well before
// requireReturnsWhileLockIsHeld does, so that the subtest is still
// running when it reports.
func waitForWritersInLock(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	buf := make([]byte, 1<<20)
	for {
		size := runtime.Stack(buf, true)
		if size == len(buf) {
			buf = make([]byte, 2*len(buf))
			continue
		}
		count := 0
		for _, stack := range strings.Split(string(buf[:size]), "\n\n") {
			if strings.Contains(stack, "sync.(*RWMutex).Lock(") && strings.Contains(stack, "(*flatBlobAccess).lockExclusive(") {
				count++
			}
		}
		if count >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("%d calls wait in lock.Lock(), while %d were expected", count, n)
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// requireReturnsWhileLockIsHeld fails unless done yields an error before
// the read lock that the test holds is released.
func requireReturnsWhileLockIsHeld(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("A call whose context is done still waits for the lock")
		return nil
	}
}

// A store's lookups hold its lock shared, and a Put() and a refresh
// take it exclusively. When lookups are slow, the calls that need it
// exclusively queue for it. A call whose caller went away must leave
// that queue instead of waiting for every call before it.
func TestFlatBlobAccessPutLeavesTheLockQueueWhenItsContextIsDone(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	helloDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969", 5)
	helloKey := local.NewKeyFromString("1-185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969-5")
	location := local.Location{
		BlockIndex:  2,
		OffsetBytes: 100,
		SizeBytes:   5,
	}

	// startWaitingWriters starts as many calls to Put() as may wait
	// in lock.Lock() at once, while the caller holds the read lock,
	// and returns once each of them waits there. It may run outside
	// the test's goroutine.
	startWaitingWriters := func(t *testing.T, blobAccess blobstore.BlobAccess, done chan<- error) {
		for range writersInLock {
			go func() {
				done <- blobAccess.Put(ctx, helloDigest, buffer.NewValidatedBufferFromByteSlice([]byte("Hello")))
			}()
		}
		waitForWritersInLock(t, writersInLock)
	}

	// finishWaitingWriters releases the read lock, and requires each
	// waiting writer to allocate, write and index its blob. The
	// writers run outside the test's goroutine, so they report with
	// t.Errorf.
	finishWaitingWriters := func(t *testing.T, keyLocationMap *mock.MockKeyLocationMap, locationBlobMap *mock.MockLocationBlobMap, lock *sync.RWMutex, done <-chan error) {
		for range writersInLock {
			putWriter := mock.NewMockLocationBlobPutWriter(ctrl)
			locationBlobMap.EXPECT().Put(int64(5)).Return(putWriter.Call, nil)
			putFinalizer := mock.NewMockLocationBlobPutFinalizer(ctrl)
			putWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(b buffer.Buffer) local.LocationBlobPutFinalizer {
				if data, err := b.ToByteSlice(10); err != nil || string(data) != "Hello" {
					t.Errorf("Put() wrote %q, %v; want \"Hello\"", data, err)
				}
				return putFinalizer.Call
			})
			putFinalizer.EXPECT().Call().Return(location, nil)
			keyLocationMap.EXPECT().Put(helloKey, location)
		}
		lock.RUnlock()
		for range writersInLock {
			require.NoError(t, <-done)
		}
	}

	t.Run("BeforeAllocating", func(t *testing.T) {
		keyLocationMap := mock.NewMockKeyLocationMap(ctrl)
		locationBlobMap := mock.NewMockLocationBlobMap(ctrl)
		var lock sync.RWMutex
		blobAccess := local.NewFlatBlobAccess(keyLocationMap, locationBlobMap, digest.KeyWithoutInstance, &lock, "cas", mock.NewMockCapabilitiesProvider(ctrl))

		// A lookup holds the lock shared, and writers wait for it.
		lock.RLock()
		writersDone := make(chan error, writersInLock)
		startWaitingWriters(t, blobAccess, writersDone)

		// Another writer's caller goes away. Its Put() returns
		// while the lookup still holds the lock, and allocates
		// nothing.
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancelledDone := make(chan error, 1)
		go func() {
			cancelledDone <- blobAccess.Put(cancelledCtx, helloDigest, buffer.NewValidatedBufferFromByteSlice([]byte("Hello")))
		}()
		cancel()
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "context canceled"), requireReturnsWhileLockIsHeld(t, cancelledDone))

		// Once the lookup ends, the waiting writers store their
		// blobs.
		finishWaitingWriters(t, keyLocationMap, locationBlobMap, &lock, writersDone)
	})

	t.Run("BeforeIndexing", func(t *testing.T) {
		keyLocationMap := mock.NewMockKeyLocationMap(ctrl)
		locationBlobMap := mock.NewMockLocationBlobMap(ctrl)
		var lock sync.RWMutex
		blobAccess := local.NewFlatBlobAccess(keyLocationMap, locationBlobMap, digest.KeyWithoutInstance, &lock, "cas", mock.NewMockCapabilitiesProvider(ctrl))

		// While a writer writes its data, a lookup takes the lock
		// shared and other writers wait for it. Then the first
		// writer's caller goes away.
		cancelledCtx, cancel := context.WithCancel(ctx)
		writersDone := make(chan error, writersInLock)
		putWriter := mock.NewMockLocationBlobPutWriter(ctrl)
		locationBlobMap.EXPECT().Put(int64(5)).Return(putWriter.Call, nil)
		putFinalizer := mock.NewMockLocationBlobPutFinalizer(ctrl)
		putWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(b buffer.Buffer) local.LocationBlobPutFinalizer {
			b.Discard()
			lock.RLock()
			startWaitingWriters(t, blobAccess, writersDone)
			cancel()
			return putFinalizer.Call
		})

		// The first writer returns without waiting for the lock
		// to index its blob: its finalizer is not called.
		cancelledDone := make(chan error, 1)
		go func() {
			cancelledDone <- blobAccess.Put(cancelledCtx, helloDigest, buffer.NewValidatedBufferFromByteSlice([]byte("Hello")))
		}()
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "context canceled"), requireReturnsWhileLockIsHeld(t, cancelledDone))

		// Once the lookup ends, the waiting writers store their
		// blobs.
		finishWaitingWriters(t, keyLocationMap, locationBlobMap, &lock, writersDone)
	})

	t.Run("RefreshInFindMissing", func(t *testing.T) {
		keyLocationMap := mock.NewMockKeyLocationMap(ctrl)
		locationBlobMap := mock.NewMockLocationBlobMap(ctrl)
		var lock sync.RWMutex
		blobAccess := local.NewFlatBlobAccess(keyLocationMap, locationBlobMap, digest.KeyWithoutInstance, &lock, "cas", mock.NewMockCapabilitiesProvider(ctrl))

		// FindMissing() finds the blob in an old block and copies
		// it. While it copies, a lookup takes the lock shared and
		// writers wait for it. Then the caller of FindMissing()
		// goes away.
		findCtx, cancel := context.WithCancel(ctx)
		getter1 := mock.NewMockLocationBlobGetter(ctrl)
		getter2 := mock.NewMockLocationBlobGetter(ctrl)
		keyLocationMap.EXPECT().Get(helloKey).Return(location, nil).Times(2)
		gomock.InOrder(
			locationBlobMap.EXPECT().Get(location).Return(getter1.Call, true),
			locationBlobMap.EXPECT().Get(location).Return(getter2.Call, true),
		)
		getter2.EXPECT().Call(helloDigest).Return(buffer.NewValidatedBufferFromByteSlice([]byte("Hello")))
		putWriter := mock.NewMockLocationBlobPutWriter(ctrl)
		locationBlobMap.EXPECT().Put(int64(5)).Return(putWriter.Call, nil)
		putFinalizer := mock.NewMockLocationBlobPutFinalizer(ctrl)
		writersDone := make(chan error, writersInLock)
		putWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(b buffer.Buffer) local.LocationBlobPutFinalizer {
			b.Discard()
			lock.RLock()
			startWaitingWriters(t, blobAccess, writersDone)
			cancel()
			return putFinalizer.Call
		})

		// FindMissing() returns without waiting for the lock to
		// index its copy: its finalizer is not called.
		findDone := make(chan error, 1)
		go func() {
			_, err := blobAccess.FindMissing(findCtx, digest.NewSetBuilder(1).Add(helloDigest).Build())
			findDone <- err
		}()
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "context canceled"), requireReturnsWhileLockIsHeld(t, findDone))

		// Once the lookup ends, the waiting writers store their
		// blobs.
		finishWaitingWriters(t, keyLocationMap, locationBlobMap, &lock, writersDone)
	})

	t.Run("RefreshInGet", func(t *testing.T) {
		keyLocationMap := mock.NewMockKeyLocationMap(ctrl)
		locationBlobMap := mock.NewMockLocationBlobMap(ctrl)
		var lock sync.RWMutex
		blobAccess := local.NewFlatBlobAccess(keyLocationMap, locationBlobMap, digest.KeyWithoutInstance, &lock, "cas", mock.NewMockCapabilitiesProvider(ctrl))

		// Get() finds the blob in an old block and copies it. The
		// blob is read through a reader that counts its
		// references, as a block device with a data integrity
		// validation cache gives. While Get() copies, a lookup
		// takes the lock shared and writers wait for it. Then the
		// caller of Get() goes away.
		getCtx, cancel := context.WithCancel(ctx)
		getter1 := mock.NewMockLocationBlobGetter(ctrl)
		getter2 := mock.NewMockLocationBlobGetter(ctrl)
		keyLocationMap.EXPECT().Get(helloKey).Return(location, nil).Times(2)
		gomock.InOrder(
			locationBlobMap.EXPECT().Get(location).Return(getter1.Call, true),
			locationBlobMap.EXPECT().Get(location).Return(getter2.Call, true),
		)
		reader := mock.NewMockReadAtCloser(ctrl)
		reader.EXPECT().Close()
		getter2.EXPECT().Call(helloDigest).Return(buffer.NewValidatedBufferFromReaderAt(reader, 5))
		putWriter := mock.NewMockLocationBlobPutWriter(ctrl)
		locationBlobMap.EXPECT().Put(int64(5)).Return(putWriter.Call, nil)
		putFinalizer := mock.NewMockLocationBlobPutFinalizer(ctrl)
		writersDone := make(chan error, writersInLock)
		putWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(b buffer.Buffer) local.LocationBlobPutFinalizer {
			b.Discard()
			lock.RLock()
			startWaitingWriters(t, blobAccess, writersDone)
			cancel()
			return putFinalizer.Call
		})

		// Get() returns without waiting for the lock to index
		// its copy: its finalizer is not called. The buffer it
		// returns holds the error, and the reader is closed.
		getDone := make(chan error, 1)
		go func() {
			_, err := blobAccess.Get(getCtx, helloDigest).ToByteSlice(10)
			getDone <- err
		}()
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "Failed to refresh blob: context canceled"), requireReturnsWhileLockIsHeld(t, getDone))

		// Once the lookup ends, the waiting writers store their
		// blobs.
		finishWaitingWriters(t, keyLocationMap, locationBlobMap, &lock, writersDone)
	})

	t.Run("RefreshInGetFromComposite", func(t *testing.T) {
		keyLocationMap := mock.NewMockKeyLocationMap(ctrl)
		locationBlobMap := mock.NewMockLocationBlobMap(ctrl)
		slicer := mock.NewMockBlobSlicer(ctrl)
		var lock sync.RWMutex
		blobAccess := local.NewFlatBlobAccess(keyLocationMap, locationBlobMap, digest.KeyWithoutInstance, &lock, "cas", mock.NewMockCapabilitiesProvider(ctrl))
		parentDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_MD5, "3e25960a79dbc69b674cd4ec67a72c62", 11)
		parentKey := local.NewKeyFromString("3-3e25960a79dbc69b674cd4ec67a72c62-11")
		childDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)
		parentLocation := local.Location{BlockIndex: 7, OffsetBytes: 42, SizeBytes: 11}

		// GetFromComposite() finds the parent in an old block,
		// copies it and slices it. The parent and the child are
		// read through readers that count their references.
		// While the parent is sliced, a lookup takes the lock
		// shared and writers wait for it. Then the caller of
		// GetFromComposite() goes away.
		getCtx, cancel := context.WithCancel(ctx)
		getter1 := mock.NewMockLocationBlobGetter(ctrl)
		getter2 := mock.NewMockLocationBlobGetter(ctrl)
		keyLocationMap.EXPECT().Get(parentKey).Return(parentLocation, nil).Times(2)
		gomock.InOrder(
			locationBlobMap.EXPECT().Get(parentLocation).Return(getter1.Call, true),
			locationBlobMap.EXPECT().Get(parentLocation).Return(getter2.Call, true),
		)
		parentReader := mock.NewMockReadAtCloser(ctrl)
		parentReader.EXPECT().Close()
		getter2.EXPECT().Call(parentDigest).Return(buffer.NewValidatedBufferFromReaderAt(parentReader, 11))
		putWriter := mock.NewMockLocationBlobPutWriter(ctrl)
		locationBlobMap.EXPECT().Put(int64(11)).Return(putWriter.Call, nil)
		putFinalizer := mock.NewMockLocationBlobPutFinalizer(ctrl)
		putWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(b buffer.Buffer) local.LocationBlobPutFinalizer {
			b.Discard()
			return putFinalizer.Call
		})
		childReader := mock.NewMockReadAtCloser(ctrl)
		childReader.EXPECT().Close()
		writersDone := make(chan error, writersInLock)
		slicer.EXPECT().Slice(gomock.Any(), childDigest).DoAndReturn(func(b buffer.Buffer, childDigest digest.Digest) (buffer.Buffer, []slicing.BlobSlice) {
			b.Discard()
			lock.RLock()
			startWaitingWriters(t, blobAccess, writersDone)
			cancel()
			return buffer.NewValidatedBufferFromReaderAt(childReader, 5), []slicing.BlobSlice{
				{Digest: childDigest, OffsetBytes: 0, SizeBytes: 5},
			}
		})

		// GetFromComposite() returns without waiting for the lock
		// to index the parent's copy and the child: the finalizer
		// is not called, and no key is added. The child it sliced
		// is discarded, so both readers are closed.
		getDone := make(chan error, 1)
		go func() {
			_, err := blobAccess.GetFromComposite(getCtx, parentDigest, childDigest, slicer).ToByteSlice(10)
			getDone <- err
		}()
		testutil.RequireEqualStatus(t, status.Error(codes.Canceled, "context canceled"), requireReturnsWhileLockIsHeld(t, getDone))

		// Once the lookup ends, the waiting writers store their
		// blobs.
		finishWaitingWriters(t, keyLocationMap, locationBlobMap, &lock, writersDone)
	})
}

// With a lookup holding the lock shared, the next writer must already
// wait in lock.Lock() while another writer waits for the readers, so
// that it takes the lock the moment the first releases it. Otherwise
// new readers enter between the two writers.
func TestFlatBlobAccessPutTwoWritersWaitInLock(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	helloDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969", 5)
	helloKey := local.NewKeyFromString("1-185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969-5")
	location := local.Location{BlockIndex: 2, OffsetBytes: 100, SizeBytes: 5}
	keyLocationMap := mock.NewMockKeyLocationMap(ctrl)
	locationBlobMap := mock.NewMockLocationBlobMap(ctrl)
	var lock sync.RWMutex
	blobAccess := local.NewFlatBlobAccess(keyLocationMap, locationBlobMap, digest.KeyWithoutInstance, &lock, "cas", mock.NewMockCapabilitiesProvider(ctrl))

	lock.RLock()
	done := make(chan error, 2)
	for range 2 {
		go func() {
			done <- blobAccess.Put(ctx, helloDigest, buffer.NewValidatedBufferFromByteSlice([]byte("Hello")))
		}()
	}
	waitForWritersInLock(t, 2)

	for range 2 {
		putWriter := mock.NewMockLocationBlobPutWriter(ctrl)
		locationBlobMap.EXPECT().Put(int64(5)).Return(putWriter.Call, nil)
		putFinalizer := mock.NewMockLocationBlobPutFinalizer(ctrl)
		putWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(b buffer.Buffer) local.LocationBlobPutFinalizer {
			b.Discard()
			return putFinalizer.Call
		})
		putFinalizer.EXPECT().Call().Return(location, nil)
		keyLocationMap.EXPECT().Put(helloKey, location)
	}
	lock.RUnlock()
	for range 2 {
		require.NoError(t, <-done)
	}
}
