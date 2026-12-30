package metricread

import (
	"fmt"
)

// tierPushdownSQL evaluates p from p.Tier's buckets. Each evaluation timestamp is snapped down
// to the tier grid and each range widened to whole buckets, at least one; each point is
// stamped at the query's own timestamp. An aligned read is evaluated as it stands.
func tierPushdownSQL(p Pushdown) string {
	q := tierRead(p)
	rows := tierInstantRowsSQL(q)
	if q.Func != "" {
		rows = tierRowsSQL(q)
	}
	sql := pushdownSQL(q, rows)
	if q.Grid == p.Grid {
		return sql
	}
	return stamp(sql, p.Grid, p.Tier.WidthMs)
}

// tierRead is p as its tier evaluates it: the grid snapped down and a range function's range
// widened to whole buckets, at least one.
func tierRead(p Pushdown) Pushdown {
	w := p.Tier.WidthMs
	q := p
	q.Grid = snap(p.Grid, w)
	if q.Func != "" {
		q.RangeMs = max(w, (p.RangeMs+w-1)/w*w)
	}
	return q
}

// snap moves g's timestamps down to the grid of width w: its step stays when a multiple of w
// and becomes w otherwise.
func snap(g Grid, w int64) Grid {
	down := func(ms int64) int64 { return ms - ((ms%w)+w)%w }
	step := g.StepMs
	if step%w != 0 {
		step = w
	}
	return Grid{StartMs: down(g.StartMs), EndMs: down(g.EndMs), StepMs: step}
}

// stamp hands each point of sql, taken at a tier timestamp, to every timestamp of g that
// snaps down to it.
func stamp(sql string, g Grid, w int64) string {
	step := max(g.StepMs, 1)
	return fmt.Sprintf("WITH %d AS start_ms, %d AS step_ms, %d AS w_ms, "+
		"intDiv(%d - start_ms, step_ms) + 1 AS n_steps "+
		"SELECT fingerprint, start_ms + k * step_ms AS t_ms, value FROM ("+
		"SELECT fingerprint, t_ms AS tier_ms, value FROM (%s)) "+
		"ARRAY JOIN range(greatest(0, if(tier_ms >= start_ms, intDiv(tier_ms - start_ms + step_ms - 1, step_ms), "+
		"-intDiv(start_ms - tier_ms, step_ms))), "+
		"least(n_steps - 1, intDiv(tier_ms + w_ms - 1 - start_ms, step_ms)) + 1) AS k "+
		"ORDER BY fingerprint, t_ms",
		g.StartMs, step, w, g.EndMs, sql)
}

// tierRowsSQL is the row shape per (fingerprint, t) from whole buckets inside (t − range, t],
// partial rows merged per bucket, carrying the columns p's function reads.
func tierRowsSQL(p Pushdown) string {
	ms := tierBuckets.merges(shapeOf(p.Func))
	return bucketRowsSQL(p, tierBuckets, p.Tier.WidthMs, ms, bucketsSQL(p, ms))
}

// tierBuckets reads a tier's partial rows merged per bucket.
var tierBuckets = bucketRead{columns: &tierColumn, reads: &columnMerges, lags: column.readsPrev,
	ms: "toUnixTimestamp64Milli(bucket)"}

// present holds when extreme col has a non-NaN sample; an empty bucket keeps it at the epoch.
func present(col string) string {
	return col + ".1 > toDateTime64(0, 3)"
}

// kahanSumMerge merges sum states compensated, falling back to the plain sum when it is not finite.
func kahanSumMerge(plain, state string) string {
	return "if(isFinite(sum(" + plain + ")), sumKahanIfMerge(" + state + "), sum(" + plain + "))"
}

// tierColumn is each column's aggregate over a window's merged buckets. penult is the previous
// bucket's last, or the bucket's own first when it is the window's only bucket.
var tierColumn = [nColumns]string{
	colFirst:     "(min(b_first.1), argMin(b_first.2, b_first.1)) AS first",
	colLast:      "(max(b_last.1), argMax(b_last.2, b_last.1)) AS last",
	colCount:     "sum(b_count) AS count",
	colSum:       kahanSumMerge("b_sum_plain", "b_sum") + " AS sum",
	colMin:       "(argMinIf(b_min.1, b_min.2, " + present("b_min") + "), ifNull(minIfOrNull(b_min.2, " + present("b_min") + "), nan)) AS min",
	colMax:       "(argMaxIf(b_max.1, b_max.2, " + present("b_max") + "), ifNull(maxIfOrNull(b_max.2, " + present("b_max") + "), nan)) AS max",
	colResets:    "sum(b_resets) + countIf(prev_in AND b_first.2 < prev_last.2) AS resets",
	colResetDrop: "sum(b_reset_drop) + sumIf(prev_last.2, prev_in AND b_first.2 < prev_last.2) AS reset_drop",
	colChanges: "sum(b_changes) + countIf(prev_in AND b_first.2 != prev_last.2 " +
		"AND NOT (isNaN(b_first.2) AND isNaN(prev_last.2))) AS changes",
	colStaleAt: "max(b_stale_at) AS stale_at",
	colPenult:  "argMax(if(prev_in, prev_last, b_first), b_ms) AS penult",
	colVar:     "varPopStableIfMerge(b_var) AS var",
}

// tierMerge is each merge of a tier's partial rows; a tier keeps no penult.
var tierMerge = [nMerges]string{
	bFirst:     "minIfMerge(first)",
	bLast:      "maxIfMerge(last)",
	bCount:     "sum(count)",
	bSum:       "sumKahanIfMergeState(sum)",
	bSumPlain:  "sum(sum_plain)",
	bVar:       "varPopStableIfMergeState(var)",
	bMin:       "argMinIfMerge(min)",
	bMax:       "argMaxIfMerge(max)",
	bResets:    "sum(resets)",
	bResetDrop: "sum(reset_drop)",
	bChanges:   "sum(changes)",
	bStaleAt:   "max(stale_at)",
}

// bucketsSQL merges the partial rows of p's tier per (fingerprint, bucket) for the buckets inside
// (start_ms − range_ms, end_ms] that hold a sample.
func bucketsSQL(p Pushdown, ms merges) string {
	return "SELECT fingerprint, bucket, " + ms.sql(&tierMerge) + " " +
		"FROM " + table(p.Tier.table, p.Cluster) + " " +
		"WHERE " + seriesIn(p.window(), p.Matchers) + " " +
		"AND bucket > fromUnixTimestamp64Milli(start_ms - range_ms) " +
		"AND bucket <= fromUnixTimestamp64Milli(end_ms) " +
		"GROUP BY fingerprint, bucket " +
		"HAVING b_count > 0"
}

// tierInstantRowsSQL is the instant selector's row shape from a tier: at each t the last of
// the bucket keyed t, when that sample lies inside the lookback (t − range, t].
func tierInstantRowsSQL(p Pushdown) string {
	return fmt.Sprintf("WITH %d AS start_ms, %d AS end_ms, %d AS step_ms, %d AS lookback_ms "+
		"SELECT fingerprint, toUnixTimestamp64Milli(bucket) AS t_ms, b_last AS last, b_stale_at AS stale_at "+
		"FROM (SELECT fingerprint, bucket, maxIfMerge(last) AS b_last, max(stale_at) AS b_stale_at FROM %s "+
		"WHERE %s "+
		"AND bucket >= fromUnixTimestamp64Milli(start_ms) AND bucket <= fromUnixTimestamp64Milli(end_ms) "+
		"AND (toUnixTimestamp64Milli(bucket) - start_ms) %% step_ms = 0 "+
		"GROUP BY fingerprint, bucket) "+
		"WHERE toUnixTimestamp64Milli(last.1) > t_ms - lookback_ms",
		p.Grid.StartMs, p.Grid.EndMs, max(p.Grid.StepMs, 1), p.RangeMs, table(p.Tier.table, p.Cluster),
		seriesIn(p.window(), p.Matchers))
}
