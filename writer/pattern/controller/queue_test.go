package controller

import (
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	clconfig "github.com/metrico/cloki-config"
	"github.com/metrico/qryn/v5/writer/config"
	"github.com/metrico/qryn/v5/writer/metric"
	"github.com/metrico/qryn/v5/writer/pattern/clustering"
	dto "github.com/prometheus/client_model/go"
)

func TestMain(m *testing.M) {
	config.Cloki = clconfig.New(clconfig.CLOKI_WRITER, nil, "", "")
	config.Cloki.Setting.DRILLDOWN_SETTINGS.LogPatternsSimilarity = 0.7
	os.Exit(m.Run())
}

func offerLines(q *patternQueue, lines []string, downsampling float64) {
	q.offer(lines, make([]uint64, len(lines)), make([]int64, len(lines)), downsampling)
}

func queuedLines(q *patternQueue) int {
	n := 0
	for len(q.jobs) > 0 {
		job := <-q.jobs
		n += len(job.lines)
		q.release(job.size)
	}
	return n
}

func TestPatternQueueStaysWithinItsBytesWhenNoWorkerKeepsUp(t *testing.T) {
	const limit = 1 << 20
	q := newPatternQueue(limit, 0)
	batch := make([]string, 100)
	for i := range batch {
		batch[i] = strings.Repeat("x", 1024)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 { // about 100 MB, with nothing reading the queue
			offerLines(q, batch, 1)
			if got := q.bytes.Load(); got > limit {
				t.Errorf("queue holds %d bytes, limit %d", got, limit)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("offering lines to a full queue blocked the caller")
	}
	if n := queuedLines(q); n == 0 || n > limit/1024 {
		t.Fatalf("queue kept %d lines", n)
	}
	if got := q.bytes.Load(); got != 0 {
		t.Fatalf("%d bytes still reserved after the queue was drained", got)
	}
}

func TestPatternQueueIsBoundedByJobsToo(t *testing.T) {
	q := newPatternQueue(1<<30, 0)
	for range maxPatternQueueJobs + 10 {
		offerLines(q, []string{"a"}, 1)
	}
	if got := queuedLines(q); got != maxPatternQueueJobs {
		t.Fatalf("queued %d jobs, want %d", got, maxPatternQueueJobs)
	}
	if got := q.bytes.Load(); got != 0 {
		t.Fatalf("%d bytes still reserved", got)
	}
}

func TestPatternQueueSamplesBeforeQueueing(t *testing.T) {
	lines := make([]string, 20000)
	for i := range lines {
		lines[i] = "line"
	}
	for _, tc := range []struct {
		downsampling float64
		min, max     int
	}{{1, 20000, 20000}, {0, 0, 0}, {0.01, 100, 350}} {
		q := newPatternQueue(1<<30, 0)
		offerLines(q, lines, tc.downsampling)
		if got := queuedLines(q); got < tc.min || got > tc.max {
			t.Errorf("downsampling %v queued %d lines, want %d to %d", tc.downsampling, got, tc.min, tc.max)
		}
	}
}

func TestPatternQueueSkipsMetricSamplesAndCopiesLines(t *testing.T) {
	q := newPatternQueue(1<<20, 0)
	body := strings.Repeat("b", 100)
	lines := []string{"", body[10:20], ""}
	q.offer(lines, []uint64{1, 2, 3}, []int64{4, 5, 6}, 1)
	job := <-q.jobs
	if len(job.lines) != 1 || job.lines[0].Fingerprint != 2 || job.lines[0].TimestampNs != 5 {
		t.Fatalf("queued %+v", job.lines)
	}
	if unsafe.StringData(job.lines[0].Line) == unsafe.StringData(lines[1]) {
		t.Fatal("the queued line still points into the request body")
	}
}

func TestPatternWorkerReleasesBytesWhenDone(t *testing.T) {
	ClusteringService = clustering.NewLogClusterer()
	t.Cleanup(func() { ClusteringService = nil })
	q := newPatternQueue(1<<20, 0)
	q.run(2, nil)
	for range 20 {
		offerLines(q, []string{"INFO request id 1 took 2 ms"}, 1)
	}
	deadline := time.Now().Add(5 * time.Second)
	for q.bytes.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d bytes still reserved", q.bytes.Load())
		}
		time.Sleep(time.Millisecond)
	}
	total := 0
	for _, s := range ClusteringService.Flush() {
		total += s.Count
	}
	if total != 20 {
		t.Fatalf("counted %d lines, want 20", total)
	}
}

func TestPatternQueueLineLimit(t *testing.T) {
	lines := []string{strings.Repeat("x", 1025), strings.Repeat("y", 1024)}
	for _, tc := range []struct{ limit, want int }{{1024, 1}, {0, 2}} {
		q := newPatternQueue(1<<20, tc.limit)
		offerLines(q, lines, 1)
		if got := queuedLines(q); got != tc.want {
			t.Errorf("limit %d queued %d lines, want %d", tc.limit, got, tc.want)
		}
	}
}

func TestPatternInsertsAreLimited(t *testing.T) {
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := range maxPatternInserts {
		wg.Add(1)
		if !startPatternInsert(1, func() { defer wg.Done(); <-release }) {
			t.Fatalf("insert %d was dropped", i)
		}
	}
	if startPatternInsert(1, func() { t.Error("an insert over the limit ran") }) {
		t.Fatal("an insert over the limit was started")
	}
	close(release)
	wg.Wait()
}

func TestStoppedPatternQueueTakesNoWorkAndHoldsNoBytes(t *testing.T) {
	before := queueBytesGauge(t)
	q := newPatternQueue(1<<20, 0)
	offerLines(q, []string{"INFO waiting line"}, 1)
	if q.bytes.Load() == 0 {
		t.Fatal("line was not queued")
	}
	q.stop()
	offerLines(q, []string{"INFO late line"}, 1)
	if got := q.bytes.Load(); got != 0 {
		t.Fatalf("%d bytes reserved after stop", got)
	}
	if len(q.jobs) != 0 {
		t.Fatalf("%d jobs queued after stop", len(q.jobs))
	}
	if got := queueBytesGauge(t); got != before {
		t.Fatalf("pattern_queue_bytes is %v after stop, want %v", got, before)
	}
}

func queueBytesGauge(t *testing.T) float64 {
	var m dto.Metric
	if err := metric.PatternQueueBytes.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}
