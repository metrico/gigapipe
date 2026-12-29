package controller

import (
	"strings"
	"sync"
	"sync/atomic"

	"github.com/metrico/qryn/v5/writer/metric"
	"github.com/metrico/qryn/v5/writer/pattern/clustering"
)

const (
	// maxPatternQueueJobs bounds the number of waiting jobs, however small.
	maxPatternQueueJobs = 4096
	// patternLineOverhead is the approximate memory of one queued line besides
	// its text: the size of clustering.LogLine.
	patternLineOverhead = 56
)

type patternJob struct {
	lines []clustering.LogLine
	size  int64
}

// patternQueue holds the lines waiting for pattern extraction, up to a fixed
// number of bytes. The bytes are released when a worker is done with the job.
type patternQueue struct {
	jobs     chan *patternJob
	bytes    atomic.Int64
	maxBytes int64
	// maxLineBytes is the longest line taken, 0 for no limit.
	maxLineBytes int
	// mu guards stopped; offer holds it shared until its job is queued.
	mu      sync.RWMutex
	stopped bool
}

func newPatternQueue(maxBytes int64, maxLineBytes int) *patternQueue {
	return &patternQueue{
		jobs:         make(chan *patternJob, maxPatternQueueJobs),
		maxBytes:     maxBytes,
		maxLineBytes: maxLineBytes,
	}
}

// run starts the workers, which return when stop is closed.
func (q *patternQueue) run(workers int, stop <-chan struct{}) {
	for range workers {
		go func() {
			var toks []clustering.Token
			for {
				select {
				case <-stop:
					return
				case job := <-q.jobs:
					toks = clusterJob(job, toks)
					clear(toks[:cap(toks)])
					q.release(job.size)
				}
			}
		}()
	}
}

func (q *patternQueue) offer(lines []string, fingerprints []uint64, timestamps []int64, downsampling float64) {
	if downsampling <= 0 {
		return
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.stopped {
		return
	}
	var picked []int
	var size int64
	tooLong := 0
	for i, line := range lines {
		// Metric samples carry no text.
		if line == "" || !sampleLine(downsampling) {
			continue
		}
		if q.maxLineBytes > 0 && len(line) > q.maxLineBytes {
			tooLong++
			continue
		}
		picked = append(picked, i)
		size += int64(len(line)) + patternLineOverhead
	}
	if tooLong > 0 {
		metric.PatternLinesTooLong.Add(float64(tooLong))
	}
	if len(picked) == 0 {
		return
	}
	if !q.reserve(size) {
		metric.PatternLinesDropped.Add(float64(len(picked)))
		return
	}
	job := &patternJob{size: size, lines: make([]clustering.LogLine, len(picked))}
	for j, i := range picked {
		job.lines[j] = clustering.LogLine{
			// Queued lines never share memory with the request body.
			Line:        strings.Clone(lines[i]),
			Fingerprint: fingerprints[i],
			TimestampNs: timestamps[i],
		}
	}
	select {
	case q.jobs <- job:
	default:
		q.release(size)
		metric.PatternLinesDropped.Add(float64(len(picked)))
	}
}

// stop makes offer drop all lines and releases the bytes of the waiting jobs.
func (q *patternQueue) stop() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopped = true
	for {
		select {
		case job := <-q.jobs:
			q.release(job.size)
		default:
			return
		}
	}
}

func (q *patternQueue) reserve(size int64) bool {
	if q.bytes.Add(size) > q.maxBytes {
		q.bytes.Add(-size)
		return false
	}
	metric.PatternQueueBytes.Add(float64(size))
	return true
}

func (q *patternQueue) release(size int64) {
	q.bytes.Add(-size)
	metric.PatternQueueBytes.Sub(float64(size))
}
