package local

import (
	"context"
	"sync"
	"time"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/blobstore/slicing"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/prometheus/client_golang/prometheus"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	flatBlobAccessPrometheusMetrics sync.Once

	flatBlobAccessRefreshesBlobs = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "flat_blob_access_refreshes_blobs",
			Help:      "The number of blobs that were refreshed when requested",
			Buckets:   append([]float64{0}, prometheus.ExponentialBuckets(1.0, 2.0, 16)...),
		},
		[]string{"storage_type", "operation"},
	)

	flatBlobAccessRefreshesDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "flat_blob_access_refreshes_duration_seconds",
			Help:      "Time spent refreshing blobs in seconds",
			Buckets:   util.DecimalExponentialBuckets(-3, 6, 2),
		},
		[]string{"storage_type", "operation"},
	)

	flatBlobAccessRefreshesSizeBytes = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "flat_blob_access_refreshes_size_bytes",
			Help:      "Size of blobs being refreshed in bytes",
			Buckets:   prometheus.ExponentialBuckets(1.0, 2.0, 33),
		},
		[]string{"storage_type", "operation"},
	)

	flatBlobAccessLockWaitsAbandoned = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "buildbarn",
			Subsystem: "blobstore",
			Name:      "flat_blob_access_lock_waits_abandoned_total",
			Help:      "Number of times a call stopped waiting for its turn to take the store's lock exclusively, because its context was done",
		},
		[]string{"storage_type", "operation"},
	)
)

type flatBlobAccess struct {
	capabilities.Provider

	keyLocationMap  KeyLocationMap
	locationBlobMap LocationBlobMap
	digestKeyFormat digest.KeyFormat

	lock        *sync.RWMutex
	refreshLock sync.Mutex
	// writeTurns holds a token for each call that waits in
	// lock.Lock(), which no context can end. It holds two, so
	// that while one writer waits for the readers in progress, the
	// next one already waits in Lock() and takes the lock the
	// moment the first releases it, as when every writer waits in
	// Lock(). With one token, the next writer starts to wait only
	// once the scheduler runs it, and new readers enter in the
	// meantime. Every other call that needs the lock exclusively
	// waits for a token in a select that also watches its context.
	// Blocked senders on a channel are served in arrival order, so
	// writers and refreshes take their turns in the order they asked
	// for them; only the two calls that hold turns can reach Lock()
	// in either order.
	writeTurns chan struct{}

	refreshesBlobsGet              prometheus.Observer
	refreshesBlobsGetFromComposite prometheus.Observer
	refreshesBlobsFindMissing      prometheus.Observer

	refreshesBlobsDurationGet              prometheus.Observer
	refreshesBlobsDurationGetFromComposite prometheus.Observer
	refreshesBlobsDurationFindMissing      prometheus.Observer
	refreshesBlobsSizeGet                  prometheus.Observer
	refreshesBlbosSizeGetFromComposite     prometheus.Observer
	refreshesBlobsSizeFindMissing          prometheus.Observer

	lockWaitsAbandonedGet              prometheus.Counter
	lockWaitsAbandonedGetFromComposite prometheus.Counter
	lockWaitsAbandonedPut              prometheus.Counter
	lockWaitsAbandonedFindMissing      prometheus.Counter
}

// NewFlatBlobAccess creates a BlobAccess that forwards all calls to
// KeyLocationMap and LocationBlobMap backend. It's called 'flat',
// because it assumes all objects are stored in a flat namespace. It
// either ignores the REv2 instance name in digests entirely, or it
// strongly partitions objects by instance name. It does not introduce
// any hierarchy.
func NewFlatBlobAccess(keyLocationMap KeyLocationMap, locationBlobMap LocationBlobMap, digestKeyFormat digest.KeyFormat, lock *sync.RWMutex, storageType string, capabilitiesProvider capabilities.Provider) blobstore.BlobAccess {
	flatBlobAccessPrometheusMetrics.Do(func() {
		prometheus.MustRegister(flatBlobAccessRefreshesBlobs)
		prometheus.MustRegister(flatBlobAccessRefreshesDurationSeconds)
		prometheus.MustRegister(flatBlobAccessRefreshesSizeBytes)
		prometheus.MustRegister(flatBlobAccessLockWaitsAbandoned)
	})

	return &flatBlobAccess{
		Provider: capabilitiesProvider,

		keyLocationMap:  keyLocationMap,
		locationBlobMap: locationBlobMap,
		digestKeyFormat: digestKeyFormat,
		lock:            lock,
		writeTurns:      make(chan struct{}, 2),

		refreshesBlobsGet:              flatBlobAccessRefreshesBlobs.WithLabelValues(storageType, "Get"),
		refreshesBlobsGetFromComposite: flatBlobAccessRefreshesBlobs.WithLabelValues(storageType, "GetFromComposite"),
		refreshesBlobsFindMissing:      flatBlobAccessRefreshesBlobs.WithLabelValues(storageType, "FindMissing"),

		refreshesBlobsDurationGet:              flatBlobAccessRefreshesDurationSeconds.WithLabelValues(storageType, "Get"),
		refreshesBlobsDurationGetFromComposite: flatBlobAccessRefreshesDurationSeconds.WithLabelValues(storageType, "GetFromComposite"),
		refreshesBlobsDurationFindMissing:      flatBlobAccessRefreshesDurationSeconds.WithLabelValues(storageType, "FindMissing"),
		refreshesBlobsSizeGet:                  flatBlobAccessRefreshesSizeBytes.WithLabelValues(storageType, "Get"),
		refreshesBlbosSizeGetFromComposite:     flatBlobAccessRefreshesSizeBytes.WithLabelValues(storageType, "GetFromComposite"),
		refreshesBlobsSizeFindMissing:          flatBlobAccessRefreshesSizeBytes.WithLabelValues(storageType, "FindMissing"),

		lockWaitsAbandonedGet:              flatBlobAccessLockWaitsAbandoned.WithLabelValues(storageType, "Get"),
		lockWaitsAbandonedGetFromComposite: flatBlobAccessLockWaitsAbandoned.WithLabelValues(storageType, "GetFromComposite"),
		lockWaitsAbandonedPut:              flatBlobAccessLockWaitsAbandoned.WithLabelValues(storageType, "Put"),
		lockWaitsAbandonedFindMissing:      flatBlobAccessLockWaitsAbandoned.WithLabelValues(storageType, "FindMissing"),
	}
}

func (ba *flatBlobAccess) getKey(digest digest.Digest) Key {
	return NewKeyFromString(digest.GetKey(ba.digestKeyFormat))
}

// lockExclusive takes the write lock. At most two calls wait in
// lock.Lock() at a time: the others wait for writeTurns, and stop
// waiting with the context's error when the context is done. Without
// this, a call whose caller has cancelled stays queued on the lock,
// holding what it received, until every writer before it has taken the
// lock. Each writer must wait for the readers in progress to finish, so
// when lookups are slow the queue of writers grows without bound.
func (ba *flatBlobAccess) lockExclusive(ctx context.Context, abandoned prometheus.Counter) error {
	select {
	case ba.writeTurns <- struct{}{}:
	case <-ctx.Done():
		abandoned.Inc()
		return util.StatusFromContext(ctx)
	}
	ba.lock.Lock()
	<-ba.writeTurns
	return nil
}

// finalizePut is called to finalize a write to the data store. This
// method must be called while holding the write lock.
func (ba *flatBlobAccess) finalizePut(putFinalizer LocationBlobPutFinalizer, key Key) (Location, error) {
	location, err := putFinalizer()
	if err != nil {
		return Location{}, err
	}
	return location, ba.keyLocationMap.Put(key, location)
}

func (ba *flatBlobAccess) Get(ctx context.Context, blobDigest digest.Digest) buffer.Buffer {
	key := ba.getKey(blobDigest)

	// Look up the blob in storage while holding a read lock.
	ba.lock.RLock()
	location, err := ba.keyLocationMap.Get(key)
	if err != nil {
		ba.lock.RUnlock()
		return buffer.NewBufferFromError(err)
	}
	getter, needsRefresh := ba.locationBlobMap.Get(location)
	if !needsRefresh {
		// The blob doesn't need to be refreshed, so we can
		// return its data directly.
		b := getter(blobDigest)
		ba.lock.RUnlock()
		return b
	}
	ba.lock.RUnlock()

	// Blob was found, but it needs to be refreshed to ensure it
	// doesn't disappear. Retry loading the blob a second time, this
	// time holding a write lock. This allows us to mutate the
	// key-location map or allocate new space to copy the blob on
	// the fly.
	//
	// TODO: Instead of copying data on the fly, should this be done
	// immediately, so that we can prevent potential duplication by
	// picking up the refresh lock?
	refreshStart := time.Now()

	if err := ba.lockExclusive(ctx, ba.lockWaitsAbandonedGet); err != nil {
		return buffer.NewBufferFromError(err)
	}
	location, err = ba.keyLocationMap.Get(key)
	if err != nil {
		ba.lock.Unlock()
		return buffer.NewBufferFromError(err)
	}
	getter, needsRefresh = ba.locationBlobMap.Get(location)
	b := getter(blobDigest)
	if !needsRefresh {
		// Some other thread managed to refresh the blob before
		// we got the write lock. No need to copy anymore.
		ba.lock.Unlock()
		return b
	}

	// Allocate space for the copy.
	putWriter, err := ba.locationBlobMap.Put(location.SizeBytes)
	ba.lock.Unlock()
	if err != nil {
		b.Discard()
		return buffer.NewBufferFromError(util.StatusWrap(err, "Failed to refresh blob"))
	}

	// Copy the object while it's been returned. Block until copying
	// has finished to apply back-pressure.
	b1, b2 := b.CloneStream()
	return b1.WithTask(func() error {
		putFinalizer := putWriter(b2)
		if err := ba.lockExclusive(ctx, ba.lockWaitsAbandonedGet); err != nil {
			return util.StatusWrap(err, "Failed to refresh blob")
		}
		_, err := ba.finalizePut(putFinalizer, key)
		if err == nil {
			ba.refreshesBlobsGet.Observe(1)
			ba.refreshesBlobsSizeGet.Observe(float64(location.SizeBytes))
			ba.refreshesBlobsDurationGet.Observe(time.Since(refreshStart).Seconds())
		}
		ba.lock.Unlock()
		if err != nil {
			return util.StatusWrap(err, "Failed to refresh blob")
		}
		return nil
	})
}

func (ba *flatBlobAccess) GetFromComposite(ctx context.Context, parentDigest, childDigest digest.Digest, slicer slicing.BlobSlicer) buffer.Buffer {
	parentKey := ba.getKey(parentDigest)
	childKey := ba.getKey(childDigest)

	// Look up the blob in storage while holding a read lock. Even
	// though the child object determines the data to be returned,
	// the parent object controls whether it needs to be refreshed.
	// We therefore look up both unconditionally.
	ba.lock.RLock()
	parentLocation, err := ba.keyLocationMap.Get(parentKey)
	if err != nil {
		ba.lock.RUnlock()
		return buffer.NewBufferFromError(err)
	}
	if _, needsRefresh := ba.locationBlobMap.Get(parentLocation); !needsRefresh {
		if childLocation, err := ba.keyLocationMap.Get(childKey); err == nil {
			// The parent object doesn't need to be
			// refreshed, and the child object exists.
			// Return the child object immediately.
			childGetter, _ := ba.locationBlobMap.Get(childLocation)
			b := childGetter(childDigest)
			ba.lock.RUnlock()
			return b
		} else if status.Code(err) != codes.NotFound {
			ba.lock.RUnlock()
			return buffer.NewBufferFromError(err)
		}
	}
	ba.lock.RUnlock()

	// The parent object was found, but it either hasn't been sliced
	// yet, or it needs to be refreshed to ensure it doesn't
	// disappear. Retry the process above, but now with write locks
	// acquired.
	ba.refreshLock.Lock()
	defer ba.refreshLock.Unlock()

	if err := ba.lockExclusive(ctx, ba.lockWaitsAbandonedGetFromComposite); err != nil {
		return buffer.NewBufferFromError(err)
	}
	parentLocation, err = ba.keyLocationMap.Get(parentKey)
	if err != nil {
		ba.lock.Unlock()
		return buffer.NewBufferFromError(err)
	}

	var bParentSlicing buffer.Buffer
	var putFinalizer LocationBlobPutFinalizer
	parentGetter, needsRefresh := ba.locationBlobMap.Get(parentLocation)
	// Add refresh start time
	refreshStart := time.Now()
	if needsRefresh {
		// The parent object needs to be refreshed and sliced.
		bParent := parentGetter(parentDigest)
		putWriter, err := ba.locationBlobMap.Put(parentLocation.SizeBytes)
		ba.lock.Unlock()
		if err != nil {
			bParent.Discard()
			return buffer.NewBufferFromError(util.StatusWrap(err, "Failed to refresh blob"))
		}

		// Copy the data while it's being sliced.
		bParent1, bParent2 := bParent.CloneStream()
		bParentSlicing = bParent1.WithTask(func() error {
			putFinalizer = putWriter(bParent2)
			return nil
		})
	} else {
		if childLocation, err := ba.keyLocationMap.Get(childKey); err == nil {
			// The parent object was refreshed and sliced in
			// the meantime.
			childGetter, _ := ba.locationBlobMap.Get(childLocation)
			b := childGetter(childDigest)
			ba.lock.Unlock()
			return b
		} else if status.Code(err) != codes.NotFound {
			ba.lock.Unlock()
			return buffer.NewBufferFromError(err)
		}

		// The parent object only needs to be sliced.
		bParentSlicing = parentGetter(parentDigest)
		ba.lock.Unlock()
	}

	// Perform the slicing.
	bChild, slices := slicer.Slice(bParentSlicing, childDigest)
	sliceKeys := make([]Key, 0, len(slices))
	for _, slice := range slices {
		sliceKeys = append(sliceKeys, ba.getKey(slice.Digest))
	}

	// Complete refreshing in case it was performed.
	if err := ba.lockExclusive(ctx, ba.lockWaitsAbandonedGetFromComposite); err != nil {
		bChild.Discard()
		return buffer.NewBufferFromError(err)
	}
	if needsRefresh {
		parentLocation, err = ba.finalizePut(putFinalizer, parentKey)
		// Add size metric before refresh
		ba.refreshesBlbosSizeGetFromComposite.Observe(float64(parentLocation.SizeBytes))
		if err != nil {
			ba.lock.Unlock()
			bChild.Discard()
			return buffer.NewBufferFromError(util.StatusWrap(err, "Failed to refresh blob"))
		}
		ba.refreshesBlobsDurationGetFromComposite.Observe(time.Since(refreshStart).Seconds())
		ba.refreshesBlobsGetFromComposite.Observe(1)
	}

	// Create key-location map entries for each of the slices. This
	// permits subsequent GetFromComposite() calls to access the
	// individual parts without any slicing.
	for i, slice := range slices {
		if err := ba.keyLocationMap.Put(sliceKeys[i], Location{
			BlockIndex:  parentLocation.BlockIndex,
			OffsetBytes: parentLocation.OffsetBytes + slice.OffsetBytes,
			SizeBytes:   slice.SizeBytes,
		}); err != nil {
			ba.lock.Unlock()
			bChild.Discard()
			return buffer.NewBufferFromError(util.StatusWrapf(err, "Failed to create child blob %#v", slice.Digest.String()))
		}
	}
	ba.lock.Unlock()
	return bChild
}

func (ba *flatBlobAccess) Put(ctx context.Context, blobDigest digest.Digest, b buffer.Buffer) error {
	sizeBytes, err := b.GetSizeBytes()
	if err != nil {
		b.Discard()
		return err
	}

	// Allocate space to store the object.
	if err := ba.lockExclusive(ctx, ba.lockWaitsAbandonedPut); err != nil {
		b.Discard()
		return err
	}
	putWriter, err := ba.locationBlobMap.Put(sizeBytes)
	ba.lock.Unlock()
	if err != nil {
		b.Discard()
		return err
	}

	// Ingest the data associated with the object. This must be done
	// without holding any locks, so that I/O can happen in
	// parallel.
	putFinalizer := putWriter(b)

	key := ba.getKey(blobDigest)
	if err := ba.lockExclusive(ctx, ba.lockWaitsAbandonedPut); err != nil {
		// The data is in its block, but no key refers to it.
		// The space it takes is reclaimed with the block.
		return err
	}
	_, err = ba.finalizePut(putFinalizer, key)
	ba.lock.Unlock()
	return err
}

func (ba *flatBlobAccess) FindMissing(ctx context.Context, digests digest.Set) (digest.Set, error) {
	// Convert all digests to Keys.
	keys := make([]Key, 0, digests.Length())
	for _, blobDigest := range digests.Items() {
		keys = append(keys, ba.getKey(blobDigest))
	}

	// Perform an initial scan to determine which blobs are present
	// in storage.
	type blobToRefresh struct {
		digest digest.Digest
		key    Key
	}
	var blobsToRefresh []blobToRefresh
	missing := digest.NewSetBuilder(0)
	ba.lock.RLock()
	for i, blobDigest := range digests.Items() {
		key := keys[i]
		if location, err := ba.keyLocationMap.Get(key); err == nil {
			_, needsRefresh := ba.locationBlobMap.Get(location)
			if needsRefresh {
				// Blob is present, but it must be
				// refreshed for it to remain present.
				// Enqueue it for the second scan.
				blobsToRefresh = append(blobsToRefresh, blobToRefresh{
					digest: blobDigest,
					key:    key,
				})
			}
		} else if status.Code(err) == codes.NotFound {
			// Blob is absent.
			missing.Add(blobDigest)
		} else {
			ba.lock.RUnlock()
			return digest.EmptySet, util.StatusWrapf(err, "Failed to get blob %#v", blobDigest.String())
		}
	}
	ba.lock.RUnlock()
	if len(blobsToRefresh) == 0 {
		return missing.Build(), nil
	}

	// One or more blobs need to be refreshed.
	//
	// We should prevent concurrent FindMissing() calls from
	// refreshing the same blobs, as that would cause data to be
	// duplicated and load to increase significantly. Pick up the
	// refresh lock to ensure bandwidth of refreshing is limited to
	// one thread.
	ba.refreshLock.Lock()
	defer ba.refreshLock.Unlock()
	// Add refresh start time before the refresh loop
	refreshStart := time.Now()
	blobsRefreshedSuccessfully := 0
	var blobRefreshSizeBytes int64
	if err := ba.lockExclusive(ctx, ba.lockWaitsAbandonedFindMissing); err != nil {
		return digest.EmptySet, err
	}
	for _, blobToRefresh := range blobsToRefresh {
		if location, err := ba.keyLocationMap.Get(blobToRefresh.key); err == nil {
			getter, needsRefresh := ba.locationBlobMap.Get(location)
			if needsRefresh {
				// Blob is present and still needs to be
				// refreshed. Allocate space for a copy.
				b := getter(blobToRefresh.digest)
				blobRefreshSizeBytes += location.SizeBytes
				putWriter, err := ba.locationBlobMap.Put(location.SizeBytes)
				ba.lock.Unlock()
				if err != nil {
					b.Discard()
					return digest.EmptySet, util.StatusWrapf(err, "Failed to refresh blob %#v", blobToRefresh.digest.String())
				}

				// Copy the data while unlocked, so that
				// concurrent requests for other data
				// continue to be serviced.
				putFinalizer := putWriter(b)

				if err := ba.lockExclusive(ctx, ba.lockWaitsAbandonedFindMissing); err != nil {
					return digest.EmptySet, err
				}
				if _, err := ba.finalizePut(putFinalizer, blobToRefresh.key); err != nil {
					ba.lock.Unlock()
					return digest.EmptySet, util.StatusWrapf(err, "Failed to refresh blob %#v", blobToRefresh.digest.String())
				}
				blobsRefreshedSuccessfully++
			}
		} else if status.Code(err) == codes.NotFound {
			// Blob disappeared between the first and second
			// scan. Simply report it as missing.
			missing.Add(blobToRefresh.digest)
		} else {
			ba.lock.Unlock()
			return digest.EmptySet, util.StatusWrapf(err, "Failed to get blob %#v", blobToRefresh.digest.String())
		}
	}
	ba.lock.Unlock()
	ba.refreshesBlobsFindMissing.Observe(float64(blobsRefreshedSuccessfully))
	ba.refreshesBlobsDurationFindMissing.Observe(time.Since(refreshStart).Seconds())
	ba.refreshesBlobsSizeFindMissing.Observe(float64(blobRefreshSizeBytes))
	return missing.Build(), nil
}
