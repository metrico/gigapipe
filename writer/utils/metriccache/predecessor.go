// Package metriccache holds the writer's per-node metric caches: the
// predecessor cache behind each staging row and the series and metadata caches
// that gate metric_series and metric_metadata rows.
package metriccache

import (
	"math"
	"sync"
	"time"
)

// staleMarkerBits is the bit pattern of the Prometheus stale marker NaN.
const staleMarkerBits uint64 = 0x7ff0000000000002

// isStaleMarker reports whether v is the stale marker, bit for bit.
func isStaleMarker(v float64) bool {
	return math.Float64bits(v) == staleMarkerBits
}

// Prev is a staging row's predecessor columns. TimestampMs 0 means unknown.
type Prev struct {
	TimestampMs int64
	Value       float64
	Aggregate   uint8
}

const predShards = 64

type predEntry struct {
	tsMs   int64
	value  float64
	seenAt int64
}

type predShard struct {
	mtx     sync.Mutex
	entries map[uint64]predEntry
}

// Predecessors maps a series fingerprint to the last non-stale sample the
// writer accepted for it.
type Predecessors struct {
	shards [predShards]predShard
	idle   time.Duration
	now    func() time.Time
}

func NewPredecessors(idle time.Duration, now func() time.Time) *Predecessors {
	if now == nil {
		now = time.Now
	}
	p := &Predecessors{idle: idle, now: now}
	for i := range p.shards {
		p.shards[i].entries = make(map[uint64]predEntry)
	}
	return p
}

// PredecessorBatch computes a batch's predecessors over the cache and the
// batch's earlier rows, without changing the cache until Commit.
type PredecessorBatch struct {
	p       *Predecessors
	entries map[uint64]batchEntry
}

type batchEntry struct {
	tsMs  int64
	value float64
	known bool
}

func (p *Predecessors) NewBatch() *PredecessorBatch {
	return &PredecessorBatch{p: p, entries: make(map[uint64]batchEntry)}
}

func (b *PredecessorBatch) Next(fp uint64, tsMs int64, value float64) Prev {
	e, ok := b.entries[fp]
	if !ok {
		s := &b.p.shards[fp%predShards]
		s.mtx.Lock()
		ce, known := s.entries[fp]
		s.mtx.Unlock()
		e = batchEntry{tsMs: ce.tsMs, value: ce.value, known: known}
	}
	var prev Prev
	if e.known {
		prev = Prev{TimestampMs: e.tsMs, Value: e.value}
	}
	if !e.known || tsMs > e.tsMs {
		prev.Aggregate = 1
		if !isStaleMarker(value) {
			e = batchEntry{tsMs: tsMs, value: value, known: true}
		}
	}
	b.entries[fp] = e
	return prev
}

// Commit advances each series of the batch to its last accepted sample unless
// the cache already holds a later one, and marks the series as seen.
func (b *PredecessorBatch) Commit() {
	now := b.p.now().UnixNano()
	for fp, e := range b.entries {
		s := &b.p.shards[fp%predShards]
		s.mtx.Lock()
		cur, ok := s.entries[fp]
		switch {
		case e.known && (!ok || e.tsMs > cur.tsMs):
			s.entries[fp] = predEntry{tsMs: e.tsMs, value: e.value, seenAt: now}
		case ok:
			cur.seenAt = now
			s.entries[fp] = cur
		}
		s.mtx.Unlock()
	}
}

// EvictIdle drops the series without a sample for the idle period.
func (p *Predecessors) EvictIdle() {
	cutoff := p.now().Add(-p.idle).UnixNano()
	for i := range p.shards {
		s := &p.shards[i]
		s.mtx.Lock()
		for fp, e := range s.entries {
			if e.seenAt <= cutoff {
				delete(s.entries, fp)
			}
		}
		s.mtx.Unlock()
	}
}
