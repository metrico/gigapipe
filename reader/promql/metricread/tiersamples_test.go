package metricread

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"
)

type fSample struct {
	t int64
	f float64
}

func (s fSample) T() int64                      { return s.t }
func (s fSample) ST() int64                     { return 0 }
func (s fSample) F() float64                    { return s.f }
func (s fSample) H() *histogram.Histogram       { return nil }
func (s fSample) FH() *histogram.FloatHistogram { return nil }
func (s fSample) Type() chunkenc.ValueType      { return chunkenc.ValFloat }
func (s fSample) Copy() chunks.Sample           { return s }

// oneSeries serves the series x read through read, which sees each selector's hints.
type oneSeries struct {
	storage.Querier
	read func(*storage.SelectHints) []Point
}

func (q oneSeries) Select(_ context.Context, _ bool, h *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	var s []chunks.Sample
	for _, p := range q.read(h) {
		if p.Ms >= h.Start && p.Ms <= h.End {
			s = append(s, fSample{p.Ms, p.V})
		}
	}
	if len(s) == 0 {
		return storage.EmptySeriesSet()
	}
	return &seriesSet{s: storage.NewListSeries(labels.FromStrings("__name__", "x"), s)}
}

// seriesSet holds one series.
type seriesSet struct {
	s    storage.Series
	done bool
}

func (s *seriesSet) Next() bool {
	ok := !s.done
	s.done = true
	return ok
}

func (s *seriesSet) At() storage.Series                { return s.s }
func (s *seriesSet) Err() error                        { return nil }
func (s *seriesSet) Warnings() annotations.Annotations { return nil }

func (q oneSeries) Close() error { return nil }

// tierOf reduces raw samples to buckets of width w keyed by their end, as the tier views do.
func tierOf(raw []Point, w int64) []Bucket {
	var res []Bucket
	key := func(ms int64) int64 { return (ms + w - 1) / w * w }
	for i, p := range raw {
		if i == 0 || key(p.Ms) != key(raw[i-1].Ms) {
			res = append(res, Bucket{})
		}
		b := &res[len(res)-1]
		if value.IsStaleNaN(p.V) {
			b.StaleAtMs = p.Ms
			continue
		}
		if b.First.Ms == 0 {
			b.First = p
		}
		b.Last = p
		b.Sum += p.V
		if !math.IsNaN(p.V) {
			if b.Min.Ms == 0 || p.V < b.Min.V {
				b.Min = p
			}
			if b.Max.Ms == 0 || p.V > b.Max.V {
				b.Max = p
			}
		}
		if i > 0 && key(raw[i-1].Ms) == key(p.Ms) && !value.IsStaleNaN(raw[i-1].V) && p.V < raw[i-1].V {
			b.Resets++
			b.ResetDrop += raw[i-1].V
		}
	}
	return res
}

// shapedRead hands the engine each bucket's samples in the shape the hinted function reads.
func shapedRead(buckets []Bucket) func(*storage.SelectHints) []Point {
	return func(h *storage.SelectHints) []Point {
		var res []Point
		for _, b := range buckets {
			res = ShapeFor(h.Func, h.Range).Points(b, res)
		}
		return res
	}
}

func evalRange(t *testing.T, read func(*storage.SelectHints) []Point, q string, start, end, step int64) promql.Matrix {
	t.Helper()
	engine := promql.NewEngine(promql.EngineOpts{MaxSamples: 1e7, Timeout: time.Minute, LookbackDelta: 5 * time.Minute})
	queryable := storage.QueryableFunc(func(int64, int64) (storage.Querier, error) { return oneSeries{read: read}, nil })
	qry, err := engine.NewRangeQuery(context.Background(), queryable, nil, q,
		time.UnixMilli(start), time.UnixMilli(end), time.Duration(step)*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	res := qry.Exec(context.Background())
	if res.Err != nil {
		t.Fatal(res.Err)
	}
	m, err := res.Matrix()
	if err != nil {
		t.Fatal(err)
	}
	return m
}

const (
	scrapeMs = 15000
	bucketMs = 300000
	t0       = 1767225600000
)

// counterWithResets is a counter scraped every 15s for three hours with resets inside buckets,
// two in one bucket, and one on a bucket edge, then a stale marker.
func counterWithResets() []Point {
	var res []Point
	v := 3.0
	for i := int64(1); i <= 720; i++ {
		switch i {
		case 30, 34, 200, 260, 500:
			v = float64(i % 7)
		default:
			v += float64(i%5 + 1)
		}
		res = append(res, Point{t0 + i*scrapeMs, v})
	}
	return append(res, Point{t0 + 720*scrapeMs + 7000, math.Float64frombits(value.StaleNaN)})
}

// gaugeWithNaN is a gauge scraped every 15s for three hours, with NaN samples.
func gaugeWithNaN() []Point {
	var res []Point
	for i := int64(1); i <= 720; i++ {
		v := float64((i*37)%101) - 50
		if i%41 == 0 {
			v = math.NaN()
		}
		res = append(res, Point{t0 + i*scrapeMs, v})
	}
	return res
}

func requireSameMatrix(t *testing.T, q string, raw, tier promql.Matrix) {
	t.Helper()
	if len(raw) != len(tier) {
		t.Fatalf("%s: %d raw series, %d tier series", q, len(raw), len(tier))
	}
	for i := range raw {
		if len(raw[i].Floats) != len(tier[i].Floats) {
			t.Fatalf("%s: %d raw points, %d tier points", q, len(raw[i].Floats), len(tier[i].Floats))
		}
		for j, r := range raw[i].Floats {
			g := tier[i].Floats[j]
			if r.T != g.T || r.F != g.F && !(math.IsNaN(r.F) && math.IsNaN(g.F)) {
				t.Errorf("%s at %d: raw %v, tier %v at %d", q, r.T, r.F, g.F, g.T)
			}
		}
	}
	if len(raw) == 0 || len(raw[0].Floats) == 0 {
		t.Fatalf("%s: no points", q)
	}
}

func TestTierShapesAnswerAsRawOverWholeBuckets(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  []Point
		qs   []string
	}{
		{"counter", counterWithResets(), []string{
			"increase(x[5m])", "increase(x[15m])", "rate(x[10m])", "resets(x[5m])", "resets(x[30m])",
			"sum_over_time(x[5m])", "sum_over_time(x[20m])",
			"max_over_time(rate(x[5m])[1h:5m])", "max_over_time(increase(x[10m])[1h:5m])",
		}},
		{"gauge", gaugeWithNaN(), []string{
			"max_over_time(x[5m])", "min_over_time(x[15m])", "last_over_time(x[10m])",
			"sum_over_time(x[10m])", "x",
		}},
	} {
		buckets := tierOf(tc.raw, bucketMs)
		raw := func(*storage.SelectHints) []Point { return tc.raw }
		for _, q := range tc.qs {
			t.Run(tc.name+" "+q, func(t *testing.T) {
				start, end := int64(t0+2*3600000), int64(t0+3*3600000)
				requireSameMatrix(t, q, evalRange(t, raw, q, start, end, bucketMs), evalRange(t, shapedRead(buckets), q, start, end, bucketMs))
			})
		}
	}
}

func TestTierGaugeShapesAnswerAsRawOverAnyBucketAlignedWindow(t *testing.T) {
	raw := gaugeWithNaN()
	buckets := tierOf(raw, bucketMs)
	read := func(*storage.SelectHints) []Point { return raw }
	for _, q := range []string{
		"max_over_time(x[25m])", "min_over_time(x[1h])", "last_over_time(x[35m] offset 10m)", "min_over_time(x[5m] offset 5m)",
	} {
		t.Run(q, func(t *testing.T) {
			start, end, step := int64(t0+2*3600000), int64(t0+3*3600000), int64(3*bucketMs)
			requireSameMatrix(t, q, evalRange(t, read, q, start, end, step), evalRange(t, shapedRead(buckets), q, start, end, step))
		})
	}
}

func TestTierIrateReadsTheBucketEnds(t *testing.T) {
	// The tier keeps no second-to-last sample, so irate over a bucket is the slope from its first to its last.
	raw := []Point{{t0 + 15000, 1}, {t0 + 30000, 2}, {t0 + 45000, 10}, {t0 + 60000, 13}}
	end := int64(t0 + 300000)
	m := evalRange(t, shapedRead(tierOf(raw, bucketMs)), "irate(x[5m])", end, end, bucketMs)
	if len(m) != 1 || len(m[0].Floats) != 1 || m[0].Floats[0].F != 12.0/45 {
		t.Fatalf("got %v, want 12/45", m)
	}
}

func TestTierSubqueryOverOneBucketWindowsHasPoints(t *testing.T) {
	// One sample per bucket leaves every 5m window with fewer than two samples.
	buckets := tierOf(counterWithResets(), bucketMs)
	last := func(*storage.SelectHints) []Point {
		var res []Point
		for _, b := range buckets {
			res = ShapeLast.Points(b, res)
		}
		return res
	}
	q := "max_over_time(rate(x[5m])[1h:5m])"
	start, end := int64(t0+2*3600000), int64(t0+3*3600000)
	if m := evalRange(t, last, q, start, end, bucketMs); len(m) != 0 {
		t.Fatalf("last samples alone answered %v", m)
	}
	if m := evalRange(t, shapedRead(buckets), q, start, end, bucketMs); len(m) != 1 || len(m[0].Floats) != 13 {
		t.Fatalf("got %v, want 13 points", m)
	}
}

func TestShapeFor(t *testing.T) {
	for _, tc := range []struct {
		fn    string
		rng   int64
		shape SampleShape
	}{
		{"rate", 300000, ShapeCounter}, {"increase", 1, ShapeCounter}, {"irate", 1, ShapeEnds},
		{"resets", 1, ShapeCounter}, {"max_over_time", 1, ShapeExtremes}, {"min_over_time", 1, ShapeExtremes},
		{"last_over_time", 1, ShapeExtremes}, {"sum_over_time", 1, ShapeSum}, {"avg_over_time", 1, ShapeEnds},
		{"delta", 1, ShapeEnds}, {"", 1, ShapeEnds}, {"rate", 0, ShapeLast}, {"sum", 0, ShapeLast}, {"", 0, ShapeLast},
	} {
		if got := ShapeFor(tc.fn, tc.rng); got != tc.shape {
			t.Errorf("ShapeFor(%q, %d) = %d, want %d", tc.fn, tc.rng, got, tc.shape)
		}
	}
}

func TestPointsAreStrictlyOrdered(t *testing.T) {
	stale := math.Float64frombits(value.StaleNaN)
	b := Bucket{First: Point{100, 5}, Last: Point{400, 2}, Min: Point{400, 2}, Max: Point{100, 5}, Resets: 3,
		ResetDrop: 9, Sum: 20, StaleAtMs: 450}
	for _, tc := range []struct {
		shape SampleShape
		want  []Point
	}{
		{ShapeLast, []Point{{400, 2}, {450, stale}}},
		{ShapeEnds, []Point{{100, 5}, {400, 2}, {450, stale}}},
		{ShapeExtremes, []Point{{100, 5}, {400, 2}, {450, stale}}},
		{ShapeSum, []Point{{400, 20}, {450, stale}}},
		{ShapeCounter, []Point{{100, 5}, {142, 9}, {185, 0}, {228, -1}, {271, 0}, {314, -1}, {357, 0}, {400, 2}, {450, stale}}},
	} {
		got := tc.shape.Points(b, nil)
		if len(got) != len(tc.want) {
			t.Errorf("shape %d: got %v, want %v", tc.shape, got, tc.want)
			continue
		}
		for i := range got {
			if got[i].Ms != tc.want[i].Ms || math.Float64bits(got[i].V) != math.Float64bits(tc.want[i].V) {
				t.Errorf("shape %d: got %v, want %v", tc.shape, got, tc.want)
				break
			}
		}
	}
}

func TestPointsLeaveOutResetsWithoutRoom(t *testing.T) {
	// Each synthetic reset needs two free ms between first and last; the rest are dropped.
	b := Bucket{First: Point{100, 5}, Last: Point{102, 2}, Resets: 2, ResetDrop: 9}
	if got := ShapeCounter.Points(b, nil); len(got) != 2 {
		t.Errorf("got %v, want first and last only", got)
	}
	b.Last.Ms = 103
	if got := ShapeCounter.Points(b, nil); len(got) != 4 {
		t.Errorf("got %v, want one reset between first and last", got)
	}
}

func TestPointsOfAStaleOnlyBucketIsItsMarker(t *testing.T) {
	got := ShapeExtremes.Points(Bucket{StaleAtMs: 500}, nil)
	if len(got) != 1 || got[0].Ms != 500 || !value.IsStaleNaN(got[0].V) {
		t.Errorf("got %v", got)
	}
}

// Dense synthetic resets shrink the engine's average sample spacing, so rate and increase over a
// bucket with many resets extrapolate less than raw; without resets they match raw.
func TestTierDenseResetsChangeExtrapolation(t *testing.T) {
	const resetBucket = 6
	counter := func(withResets bool) []Point {
		var res []Point
		v := 0.0
		for i := int64(1); i <= 240; i++ {
			v += 10
			if withResets && i > resetBucket*20+1 && i < (resetBucket+1)*20 {
				v = float64(200 - i)
			}
			res = append(res, Point{t0 + i*scrapeMs, v})
		}
		return res
	}
	start, end := int64(t0+bucketMs), int64(t0+12*bucketMs)
	at := int64(t0 + (resetBucket+1)*bucketMs)
	for _, withResets := range []bool{false, true} {
		raw := counter(withResets)
		read := func(*storage.SelectHints) []Point { return raw }
		for _, q := range []string{"increase(x[5m])", "rate(x[5m])"} {
			rm := evalRange(t, read, q, start, end, bucketMs)
			tm := evalRange(t, shapedRead(tierOf(raw, bucketMs)), q, start, end, bucketMs)
			if !withResets {
				requireSameMatrix(t, q, rm, tm)
				continue
			}
			for j, r := range rm[0].Floats {
				g := tm[0].Floats[j]
				if differs := r.F != g.F; differs != (r.T == at) {
					t.Errorf("%s at %d: raw %v, tier %v", q, r.T, r.F, g.F)
				}
			}
		}
	}
}
