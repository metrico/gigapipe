package metricread

import (
	"fmt"
	"slices"
	"strings"
)

// bucketRead is a source of buckets keyed by their end: the columns a window's row takes from
// them, the bucket merges each column reads, and the bucket key in unix ms.
type bucketRead struct {
	columns *[nColumns]string
	reads   *[nColumns][]merge
	// lags reports whether a column reads the previous bucket's last.
	lags func(column) bool
	ms   string
}

// bucketRowsSQL is the row shape per (fingerprint, t) from the buckets of width widthMs that
// buckets selects, carrying the columns p's function reads. A bucket keyed K holds (K − w, K]
// and serves every t with K ≤ t ≤ K − w + range. The pair spanning two buckets is the previous
// bucket's last and this bucket's first, counted when the previous bucket is in the window.
func bucketRowsSQL(p Pushdown, b bucketRead, widthMs int64, ms merges, buckets string) string {
	cols := shapeOf(p.Func)
	prevIn, lag, window := "", "", ""
	if slices.ContainsFunc(cols, b.lags) {
		prevIn = ", prev_b_ms > 0 AND prev_b_ms > start_ms + k * step_ms - range_ms AS prev_in"
		lag = "lagInFrame(b_last) OVER w AS prev_last, lagInFrame(b_ms) OVER w AS prev_b_ms, "
		window = " WINDOW w AS (PARTITION BY fingerprint ORDER BY bucket ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
	}
	return fmt.Sprintf("WITH %d AS start_ms, %d AS end_ms, %d AS step_ms, %d AS range_ms, %d AS w_ms, "+
		"intDiv(end_ms - start_ms, step_ms) + 1 AS n_steps%s "+
		"SELECT fingerprint, start_ms + k * step_ms AS t_ms, %s "+
		"FROM (SELECT fingerprint, %s, "+
		"%s AS b_ms, %s"+
		"greatest(0, if(b_ms >= start_ms, intDiv(b_ms - start_ms + step_ms - 1, step_ms), "+
		"-intDiv(start_ms - b_ms, step_ms))) AS k_min, "+
		"least(n_steps - 1, intDiv(b_ms - w_ms + range_ms - start_ms, step_ms)) AS k_max "+
		"FROM (%s)%s) "+
		"ARRAY JOIN range(k_min, k_max + 1) AS k "+
		"GROUP BY fingerprint, k "+
		"HAVING count > 0",
		p.Grid.StartMs, p.Grid.EndMs, max(p.Grid.StepMs, 1), p.RangeMs, widthMs, prevIn,
		cols.list(b.columns), ms.names(), b.ms, lag, buckets, window)
}

// merge is one per-bucket value a window's row is built from.
type merge int

// The bucket merges, in the order a bucket carries them; b_count is always carried.
const (
	bFirst merge = iota
	bLast
	bCount
	bSum
	bSumPlain
	bVar
	bMin
	bMax
	bResets
	bResetDrop
	bChanges
	bStaleAt
	bPenult
	nMerges
)

// mergeName is each merge's alias.
var mergeName = [nMerges]string{
	bFirst: "b_first", bLast: "b_last", bCount: "b_count", bSum: "b_sum", bSumPlain: "b_sum_plain", bVar: "b_var", bMin: "b_min",
	bMax: "b_max", bResets: "b_resets", bResetDrop: "b_reset_drop", bChanges: "b_changes",
	bStaleAt: "b_stale_at", bPenult: "b_penult",
}

// columnMerges is the bucket merges each column's tier aggregate reads.
var columnMerges = [nColumns][]merge{
	colFirst:     {bFirst},
	colLast:      {bLast},
	colCount:     {bCount},
	colSum:       {bSum, bSumPlain},
	colMin:       {bMin, bMax},
	colMax:       {bMin, bMax},
	colResets:    {bResets, bFirst},
	colResetDrop: {bResetDrop, bFirst},
	colChanges:   {bChanges, bFirst},
	colStaleAt:   {bStaleAt},
	colPenult:    {bFirst},
	colVar:       {bVar},
}

// merges is a set of bucket merges.
type merges [nMerges]bool

// merges is the bucket merges the shape reads from b; the predecessor is the previous bucket's last.
func (b bucketRead) merges(s shape) merges {
	var res merges
	for _, c := range s {
		for _, m := range b.reads[c] {
			res[m] = true
		}
		if b.lags(c) {
			res[bLast] = true
		}
	}
	return res
}

func (ms merges) names() string {
	var res []string
	for m, ok := range ms {
		if ok {
			res = append(res, mergeName[m])
		}
	}
	return strings.Join(res, ", ")
}

// sql lists the merges, each from aggs.
func (ms merges) sql(aggs *[nMerges]string) string {
	var res []string
	for m, ok := range ms {
		if ok {
			res = append(res, aggs[m]+" AS "+mergeName[m])
		}
	}
	return strings.Join(res, ", ")
}
