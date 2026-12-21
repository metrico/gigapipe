package metriccache

import (
	"encoding/binary"
	"sync"
	"time"
	"unsafe"

	"github.com/VictoriaMetrics/fastcache"
	"github.com/metrico/qryn/v5/shared/metricindex"
)

const (
	fingerprintCacheBytes = 100 * 1024 * 1024
	fingerprintStripes    = 256
	seriesIndexLagMs      = int64(metricindex.SeriesIndexLag / time.Millisecond)
)

// Fingerprints is the fingerprint cache: per series, the (first_seen,
// last_seen) of the last metric_series row emitted since the last Reset.
type Fingerprints struct {
	seen    *fastcache.Cache
	stripes [fingerprintStripes]sync.Mutex
}

func NewFingerprints() *Fingerprints {
	return &Fingerprints{seen: fastcache.New(fingerprintCacheBytes)}
}

// Need reports whether samples of fp spanning [minMs, maxMs] need a
// metric_series row, and returns that row's bounds: the union of the last
// emitted row and the samples. A row is needed on first sight, below the
// emitted first_seen, or more than SeriesIndexLag above the emitted last_seen.
// It leaves the cache unchanged.
func (f *Fingerprints) Need(fp uint64, minMs, maxMs int64) (firstMs, lastMs int64, ok bool) {
	mtx := &f.stripes[fp%fingerprintStripes]
	mtx.Lock()
	defer mtx.Unlock()
	return f.need(fp, minMs, maxMs)
}

// Commit records a written metric_series row of fp, widened by the row
// already recorded.
func (f *Fingerprints) Commit(fp uint64, firstMs, lastMs int64) {
	mtx := &f.stripes[fp%fingerprintStripes]
	mtx.Lock()
	defer mtx.Unlock()
	if first, last, ok := f.get(fp); ok {
		firstMs, lastMs = min(firstMs, first), max(lastMs, last)
	}
	f.set(fp, firstMs, lastMs)
}

func (f *Fingerprints) need(fp uint64, minMs, maxMs int64) (firstMs, lastMs int64, ok bool) {
	if first, last, ok := f.get(fp); ok {
		if minMs >= first && maxMs <= last+seriesIndexLagMs {
			return 0, 0, false
		}
		minMs, maxMs = min(minMs, first), max(maxMs, last)
	}
	return minMs, maxMs, true
}

func (f *Fingerprints) get(fp uint64) (firstMs, lastMs int64, ok bool) {
	var buf [16]byte
	v, ok := f.seen.HasGet(buf[:0], fpKey(&fp))
	if !ok || len(v) != 16 {
		return 0, 0, false
	}
	return int64(binary.LittleEndian.Uint64(v)), int64(binary.LittleEndian.Uint64(v[8:])), true
}

func (f *Fingerprints) set(fp uint64, firstMs, lastMs int64) {
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], uint64(firstMs))
	binary.LittleEndian.PutUint64(buf[8:], uint64(lastMs))
	f.seen.Set(fpKey(&fp), buf[:])
}

func fpKey(fp *uint64) []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(fp)), 8)
}

func (f *Fingerprints) Reset() {
	f.seen.Reset()
}
