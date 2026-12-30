package metricread

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
)

// SampleShape is which samples of each tier bucket the engine reads.
type SampleShape int

const (
	// ShapeLast is the bucket's last sample.
	ShapeLast SampleShape = iota
	// ShapeEnds is the bucket's first and last samples.
	ShapeEnds
	// ShapeCounter is the first and last samples with one synthetic reset per reset of the
	// bucket between them, the first carrying the bucket's reset drop.
	ShapeCounter
	// ShapeExtremes is the first, min, max and last samples.
	ShapeExtremes
	// ShapeSum is one sample at the last sample's timestamp holding the bucket's sum.
	ShapeSum
)

// ShapeFor is the shape the engine reads for a selector under the function fn over rangeMs;
// a selector with no range is read as an instant vector.
func ShapeFor(fn string, rangeMs int64) SampleShape {
	if rangeMs <= 0 {
		return ShapeLast
	}
	switch fn {
	case "rate", "increase", "resets":
		return ShapeCounter
	case "max_over_time", "min_over_time", "last_over_time":
		return ShapeExtremes
	case "sum_over_time":
		return ShapeSum
	}
	return ShapeEnds
}

// Point is one sample at its unix ms.
type Point struct {
	Ms int64
	V  float64
}

// Bucket is what a tier keeps of one bucket. A point at Ms 0 is absent; StaleAtMs is 0 when
// the bucket holds no stale marker.
type Bucket struct {
	First, Last, Min, Max Point
	Resets                uint64
	ResetDrop, Sum        float64
	StaleAtMs             int64
}

// Points appends the bucket's samples in shape s to dst, strictly ordered, followed by the
// bucket's latest stale marker when that comes after its last sample.
func (s SampleShape) Points(b Bucket, dst []Point) []Point {
	start := len(dst)
	if b.Last.Ms > 0 {
		switch s {
		case ShapeLast:
			dst = append(dst, b.Last)
		case ShapeSum:
			dst = append(dst, Point{b.Last.Ms, b.Sum})
		case ShapeExtremes:
			dst = append(dst, b.First, b.Last)
			for _, p := range []Point{b.Min, b.Max} {
				if p.Ms > 0 {
					dst = append(dst, p)
				}
			}
			slices.SortStableFunc(dst[start:], func(a, b Point) int { return cmp.Compare(a.Ms, b.Ms) })
		case ShapeCounter:
			dst = append(dst, b.First)
			dst = appendResets(dst, b)
			dst = append(dst, b.Last)
		default:
			dst = append(dst, b.First, b.Last)
		}
		dst = append(dst[:start], slices.CompactFunc(dst[start:], func(a, b Point) bool { return a.Ms == b.Ms })...)
	}
	if b.StaleAtMs > b.Last.Ms {
		dst = append(dst, Point{b.StaleAtMs, math.Float64frombits(value.StaleNaN)})
	}
	return dst
}

// appendResets appends b's resets between first and last: reset drop, 0, then −1, 0 per further reset,
// so increase is last − first + reset drop. Resets without room for distinct timestamps are left out.
func appendResets(dst []Point, b Bucket) []Point {
	n := int64(b.Resets)
	gap := b.Last.Ms - b.First.Ms
	n = min(n, (gap-1)/2)
	for i := int64(1); i <= 2*n; i++ {
		v := 0.0
		switch {
		case i == 1:
			v = b.ResetDrop
		case i%2 == 1:
			// Only rate, increase and resets read these points, and none expose values; a drop from 0 adds nothing.
			v = -1
		}
		dst = append(dst, Point{b.First.Ms + i*gap/(2*n+1), v})
	}
	return dst
}

// noExtreme is a (timestamp, value) merge left unread, at the epoch as a bucket with no sample.
const noExtreme = "(toDateTime64(0, 3), 0.)"

// sampleMerges is each tier bucket merge TierSamplesSQL reads. A merge with shapes is read only
// for those shapes, and its none constant stands in for the others; one without is always read.
var sampleMerges = []struct {
	merge  merge
	none   string
	shapes []SampleShape
}{
	{bFirst, noExtreme, []SampleShape{ShapeEnds, ShapeCounter, ShapeExtremes}},
	{bLast, "", nil},
	{bMin, noExtreme, []SampleShape{ShapeExtremes}},
	{bMax, noExtreme, []SampleShape{ShapeExtremes}},
	{bResets, "toUInt64(0)", []SampleShape{ShapeCounter}},
	{bResetDrop, "0.", []SampleShape{ShapeCounter}},
	{bSum, "0.", []SampleShape{ShapeSum}},
	{bStaleAt, "", nil},
}

// TierSamplesSQL selects what shape s reads of each tier bucket keyed after w.FromMs and before
// w.ToMs + width, in ScanBucket's row layout, ordered by fingerprint and bucket.
func TierSamplesSQL(w Window, t Tier, s SampleShape, selectors ...[]*labels.Matcher) string {
	merges := make([]string, len(sampleMerges))
	for i, m := range sampleMerges {
		sql := tierMerge[m.merge]
		if m.merge == bSum {
			sql = kahanSumMerge("sum_plain", "sum")
		}
		if m.shapes != nil && !slices.Contains(m.shapes, s) {
			sql = m.none
		}
		merges[i] = sql + " AS " + mergeName[m.merge]
	}
	return fmt.Sprintf("SELECT fingerprint, b_first.1, b_first.2, b_last.1, b_last.2, b_min.1, b_min.2, "+
		"b_max.1, b_max.2, b_resets, b_reset_drop, b_sum, b_stale_at "+
		"FROM (SELECT fingerprint, bucket, %s "+
		"FROM %s "+
		"WHERE %s "+
		"AND bucket > fromUnixTimestamp64Milli(%d) "+
		"AND bucket < fromUnixTimestamp64Milli(%d) "+
		"GROUP BY fingerprint, bucket) "+
		"ORDER BY fingerprint, bucket",
		strings.Join(merges, ", "), table(t.table, w.Cluster), seriesIn(w, selectors...), w.FromMs, w.ToMs+t.WidthMs)
}

// ScanBucket reads one TierSamplesSQL row through scan into its fingerprint and bucket.
// A timestamp at or before the epoch reads as absent, Ms 0.
func ScanBucket(scan func(dest ...any) error) (uint64, Bucket, error) {
	var (
		fp                      uint64
		b                       Bucket
		first, last, mn, mx, st time.Time
	)
	if err := scan(&fp, &first, &b.First.V, &last, &b.Last.V, &mn, &b.Min.V, &mx, &b.Max.V,
		&b.Resets, &b.ResetDrop, &b.Sum, &st); err != nil {
		return 0, Bucket{}, err
	}
	b.First.Ms, b.Last.Ms, b.Min.Ms, b.Max.Ms, b.StaleAtMs = ms(first), ms(last), ms(mn), ms(mx), ms(st)
	return fp, b, nil
}

func ms(t time.Time) int64 {
	return max(t.UnixMilli(), 0)
}
