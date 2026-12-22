package metriccache

import (
	"math"
	"sync"
	"testing"
	"time"
)

var staleNaN = math.Float64frombits(0x7ff0000000000002)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newTestPredecessors() (*Predecessors, *clock) {
	c := &clock{t: time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)}
	return NewPredecessors(time.Hour, c.now), c
}

// next computes one sample's predecessor in its own batch and commits it.
func next(p *Predecessors, fp uint64, tsMs int64, value float64) Prev {
	b := p.NewBatch()
	prev := b.Next(fp, tsMs, value)
	b.Commit()
	return prev
}

func TestPredecessorsInOrder(t *testing.T) {
	p, _ := newTestPredecessors()
	if got, want := next(p, 1, 1000, 5), (Prev{0, 0, 1}); got != want {
		t.Fatalf("first sample: got %+v, want %+v", got, want)
	}
	if got, want := next(p, 1, 2000, 7), (Prev{1000, 5, 1}); got != want {
		t.Fatalf("second sample: got %+v, want %+v", got, want)
	}
	if got, want := next(p, 2, 2000, 1), (Prev{0, 0, 1}); got != want {
		t.Fatalf("other series: got %+v, want %+v", got, want)
	}
}

func TestPredecessorsOutOfOrderAndDuplicate(t *testing.T) {
	p, _ := newTestPredecessors()
	next(p, 1, 1000, 5)
	next(p, 1, 3000, 9)
	if got, want := next(p, 1, 2000, 7), (Prev{3000, 9, 0}); got != want {
		t.Fatalf("out of order: got %+v, want %+v", got, want)
	}
	if got, want := next(p, 1, 3000, 10), (Prev{3000, 9, 0}); got != want {
		t.Fatalf("duplicate: got %+v, want %+v", got, want)
	}
	if got, want := next(p, 1, 4000, 11), (Prev{3000, 9, 1}); got != want {
		t.Fatalf("after out of order and duplicate: got %+v, want %+v", got, want)
	}
}

func TestPredecessorsStaleMarker(t *testing.T) {
	p, _ := newTestPredecessors()
	if got, want := next(p, 1, 500, staleNaN), (Prev{0, 0, 1}); got != want {
		t.Fatalf("marker as first sample: got %+v, want %+v", got, want)
	}
	if got, want := next(p, 1, 1000, 5), (Prev{0, 0, 1}); got != want {
		t.Fatalf("sample after a first marker: got %+v, want %+v", got, want)
	}
	if got, want := next(p, 1, 2000, staleNaN), (Prev{1000, 5, 1}); got != want {
		t.Fatalf("marker: got %+v, want %+v", got, want)
	}
	if got, want := next(p, 1, 3000, 6), (Prev{1000, 5, 1}); got != want {
		t.Fatalf("sample after marker: got %+v, want %+v", got, want)
	}
}

func TestPredecessorsNaNIsAPredecessor(t *testing.T) {
	p, _ := newTestPredecessors()
	next(p, 1, 1000, math.NaN())
	got := next(p, 1, 2000, 1)
	if got.TimestampMs != 1000 || !math.IsNaN(got.Value) || got.Aggregate != 1 {
		t.Fatalf("got %+v, want the plain NaN at 1000 as predecessor", got)
	}
}

func TestPredecessorsEvictIdle(t *testing.T) {
	p, c := newTestPredecessors()
	next(p, 1, 1000, 5)
	next(p, 2, 1000, 5)
	c.t = c.t.Add(30 * time.Minute)
	next(p, 2, 2000, 6)
	c.t = c.t.Add(30 * time.Minute)
	p.EvictIdle()
	if got, want := next(p, 1, 3000, 7), (Prev{0, 0, 1}); got != want {
		t.Fatalf("evicted series: got %+v, want %+v", got, want)
	}
	if got, want := next(p, 2, 3000, 7), (Prev{2000, 6, 1}); got != want {
		t.Fatalf("live series: got %+v, want %+v", got, want)
	}
}

// Concurrent commits leave each series at its latest accepted sample.
func TestPredecessorsConcurrentCommits(t *testing.T) {
	p, _ := newTestPredecessors()
	const workers, perWorker = 8, 2000
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range perWorker {
				ts := int64(k*workers+w) + 1
				next(p, 1, ts, float64(ts))
			}
		}()
	}
	wg.Wait()
	const last = int64(workers * perWorker)
	if got, want := p.NewBatch().Next(1, last+1, 0), (Prev{last, float64(last), 1}); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestPredecessorBatchCommitsOnlyOnCommit(t *testing.T) {
	p, _ := newTestPredecessors()
	next(p, 1, 1000, 5)
	b := p.NewBatch()
	if got, want := b.Next(1, 2000, 6), (Prev{1000, 5, 1}); got != want {
		t.Fatalf("batch row 0: got %+v, want %+v", got, want)
	}
	if got, want := b.Next(1, 3000, 7), (Prev{2000, 6, 1}); got != want {
		t.Fatalf("batch row 1: got %+v, want %+v", got, want)
	}
	if got, want := p.NewBatch().Next(1, 2000, 6), (Prev{1000, 5, 1}); got != want {
		t.Fatalf("before Commit: got %+v, want %+v", got, want)
	}
	b.Commit()
	if got, want := p.NewBatch().Next(1, 2000, 6), (Prev{3000, 7, 0}); got != want {
		t.Fatalf("after Commit: got %+v, want %+v", got, want)
	}
	next(p, 1, 9000, 9)
	b.Commit()
	if got, want := p.NewBatch().Next(1, 10000, 1), (Prev{9000, 9, 1}); got != want {
		t.Fatalf("a Commit must not move a series back: got %+v, want %+v", got, want)
	}
}
