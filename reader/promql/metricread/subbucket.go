package metricread

import (
	"slices"
	"strings"

	"github.com/metrico/qryn/v5/shared/metriccolumn"
)

// A raw range function reads sub-buckets at least subBucketMinMs wide over windows of at least
// subBucketMinSteps steps.
const (
	subBucketMinMs    = 60000
	subBucketMinSteps = 30
)

// subBucketMs is the width a raw read of p groups samples into before the fan-out, gcd(step,
// range), or 0 to fan out each sample.
func subBucketMs(p Pushdown) int64 {
	step, rng := p.Grid.StepMs, p.RangeMs
	// The instant selector fans out each sample.
	if p.Func == "" || step <= 0 || rng < subBucketMinSteps*step {
		return 0
	}
	if w := gcd(step, rng); w >= subBucketMinMs {
		return w
	}
	return 0
}

func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// subBucketRowsSQL is the raw row shape per (fingerprint, t) read through sub-buckets of width
// w, each built as a tier bucket is. Sub-bucket ends lie on start + j·w; as w divides both step
// and range, both ends of every window (t − range, t] lie on that grid, so a window is exactly
// range / w whole sub-buckets.
func subBucketRowsSQL(p Pushdown, w int64) string {
	cols := shapeOf(p.Func)
	ms := subBuckets.merges(cols)
	return bucketRowsSQL(p, subBuckets, w, ms, subBucketsSQL(p, ms, cols))
}

// subBuckets reads raw samples grouped per sub-bucket. Each sub-bucket keeps the penult of its
// last sample, so irate and idelta stay exact.
var subBuckets = bucketRead{columns: &subBucketColumn, reads: &subBucketReads, lags: column.pairsAcross, ms: "bucket"}

// subBucketColumn is each column's aggregate over a window's sub-buckets.
var subBucketColumn = func() [nColumns]string {
	c := tierColumn
	c[colPenult] = "argMax(b_penult, b_ms) AS penult"
	return c
}()

// subBucketReads is the sub-bucket merges each column's aggregate reads.
var subBucketReads = func() [nColumns][]merge {
	r := columnMerges
	r[colPenult] = []merge{bPenult}
	return r
}()

// pairsAcross reports whether a column counts pairs of samples, inside a sub-bucket and across
// the edge between two.
func (c column) pairsAcross() bool {
	return c == colResets || c == colResetDrop || c == colChanges
}

// subBucketMerge is each merge over a sub-bucket's raw samples, as the tier views reduce a bucket.
// paired holds for a sample whose predecessor lies in the same sub-bucket.
var subBucketMerge = func() (res [nMerges]string) {
	for m, name := range mergeName {
		res[m] = metriccolumn.Named(strings.TrimPrefix(name, "b_")).Bucket()
	}
	return res
}()

// subBucketsSQL groups p's raw samples per (fingerprint, sub-bucket) holding a non-stale sample,
// keyed by the sub-bucket's end in unix ms.
func subBucketsSQL(p Pushdown, ms merges, cols shape) string {
	window := ""
	if cols.prev() {
		window = ", " + prevSQL
	}
	if slices.ContainsFunc(cols, column.pairsAcross) {
		window += ", NOT stale AND prev_ms > start_ms + (j - 1) * w_ms AS paired"
	}
	return "SELECT fingerprint, start_ms + j * w_ms AS bucket, " + ms.sql(&subBucketMerge) + " " +
		"FROM (SELECT fingerprint, timestamp, value, " +
		"toUnixTimestamp64Milli(timestamp) AS ts_ms, " +
		metriccolumn.StaleOf("value") + " AS stale, " +
		"if(ts_ms >= start_ms, intDiv(ts_ms - start_ms + w_ms - 1, w_ms), -intDiv(start_ms - ts_ms, w_ms)) AS j" +
		window + " " +
		"FROM (" + rawWindowSQL(p) + ")) " +
		"GROUP BY fingerprint, j HAVING b_count > 0"
}

// FanOut is the number of evaluation steps each row of p's raw read joins: range / sub-bucket
// width where sub-buckets apply, ceil(range / step) otherwise, and 1 for an instant query.
func FanOut(p Pushdown) int64 {
	if w := subBucketMs(p); w > 0 {
		return p.RangeMs / w
	}
	if p.Grid.StepMs <= 0 {
		return 1
	}
	return (p.RangeMs + p.Grid.StepMs - 1) / p.Grid.StepMs
}

// SubBucketed reports whether p's raw read groups samples into sub-buckets.
func SubBucketed(p Pushdown) bool {
	return subBucketMs(p) > 0
}
