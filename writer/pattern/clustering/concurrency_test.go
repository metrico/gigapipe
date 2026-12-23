package clustering

import (
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// blockingPatternStore keeps GetPatternIDs waiting until release is closed.
type blockingPatternStore struct {
	entered chan struct{}
	release chan struct{}
}

func (b *blockingPatternStore) GetPatternIDs() ([][2]uint64, error) {
	close(b.entered)
	<-b.release
	return nil, nil
}

func (b *blockingPatternStore) GetPatterns([]uint64) ([]PatternInfo, error) {
	return nil, nil
}

func TestAddAndFlushDoNotWaitForASlowSync(t *testing.T) {
	c := NewLogClusterer()
	store := &blockingPatternStore{entered: make(chan struct{}), release: make(chan struct{})}
	syncDone := make(chan error, 1)
	go func() { syncDone <- c.SyncPatterns(store) }()
	<-store.entered

	done := make(chan struct{})
	go func() {
		defer close(done)
		addEach(c, requestLines, 10)
		c.Flush()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		close(store.release)
		t.Fatal("Add and Flush waited for the pattern store")
	}
	close(store.release)
	if err := <-syncDone; err != nil {
		t.Fatal(err)
	}
}

// advancingPatternStore generalizes a local cluster while the store is being
// read, then returns an older iteration of the same pattern.
type advancingPatternStore struct {
	id      uint64
	advance func()
}

func (a *advancingPatternStore) GetPatternIDs() ([][2]uint64, error) {
	return [][2]uint64{{a.id, ^uint64(0) >> 1}}, nil
}

func (a *advancingPatternStore) GetPatterns([]uint64) ([]PatternInfo, error) {
	a.advance()
	return []PatternInfo{{Id: a.id, IterationId: 1, Tokens: Lex("stale tokens", nil)}}, nil
}

func TestSyncKeepsALocalPatternThatIsNewerThanTheStore(t *testing.T) {
	c := NewLogClusterer()
	addEach(c, requestLines[:1], 10)
	var id uint64
	for k := range patternsOf(c.Flush()) {
		id = k
	}
	store := &advancingPatternStore{id: id, advance: func() { addEach(c, requestLines[1:], 10) }}
	if err := c.SyncPatterns(store); err != nil {
		t.Fatal(err)
	}
	addEach(c, requestLines[:1], 10)
	res := patternsOf(c.Flush())
	if len(res) != 1 {
		t.Fatalf("got %d patterns, want 1", len(res))
	}
	if got := joinTokens(res[id].Tokens); got == "stale tokens" {
		t.Fatal("sync replaced a newer local pattern with an older one")
	}
	if res[id].Count != 20 {
		t.Fatalf("count = %d, want 20", res[id].Count)
	}
}

func TestConcurrentAddsCountEveryLine(t *testing.T) {
	const workers, perWorker = 8, 500
	c := NewLogClusterer()
	addEach(c, requestLines, 10)
	c.Flush()

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWorker {
				line := "INFO request id " + strconv.Itoa(i) + " took 5 ms"
				c.Add(&LogLine{
					Line: line, Tokens: Lex(line, nil),
					Fingerprint: uint64(w), TimestampNs: int64(i) * 1e9,
				})
			}
		}()
	}
	wg.Wait()
	total := 0
	for _, s := range c.Flush() {
		total += s.Count
	}
	if total != workers*perWorker {
		t.Fatalf("counted %d lines, want %d", total, workers*perWorker)
	}
}

var requestLines = []string{
	"INFO request id 4821 took 37 ms",
	"INFO request id 5930 took 12 ms",
}

// addEach adds every line n times, enough for its cluster to be flushed.
func addEach(c *LogClusterer, lines []string, n int) {
	for i, line := range lines {
		for range n {
			c.Add(&LogLine{
				Line:        line,
				Tokens:      Lex(line, nil),
				Fingerprint: uint64(i + 1),
				TimestampNs: 1_700_000_000_000_000_000,
			})
		}
	}
}

// patternsOf groups flushed samples by pattern id, summing their counts.
func patternsOf(samples []LogClusterSample) map[uint64]LogClusterSample {
	res := map[uint64]LogClusterSample{}
	for _, s := range samples {
		agg, ok := res[s.PatternId]
		if !ok {
			agg = s
			agg.Count = 0
		}
		agg.Count += s.Count
		res[s.PatternId] = agg
	}
	return res
}

func joinTokens(toks []Token) string {
	var b strings.Builder
	for _, t := range toks {
		b.WriteString(t.Value)
	}
	return b.String()
}

func TestConcurrentMatchIsRaceFree(t *testing.T) {
	c := NewLogClusterer()
	addEach(c, requestLines[:1], 1)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			addEach(c, requestLines[:1], 200)
		}()
	}
	wg.Wait()
}
