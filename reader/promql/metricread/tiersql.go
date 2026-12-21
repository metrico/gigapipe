package metricread

// tierColumn is each column's aggregate over the merged buckets of a window. penult is the
// previous bucket's last, or the bucket's own first when it is the window's only bucket; var
// merges the variance states of every bucket in the window. An all-NaN bucket holds min +Inf
// and max −Inf.
var tierColumn = [nColumns]string{
	colFirst:     "(min(b_first.1), argMin(b_first.2, b_first.1)) AS first",
	colLast:      "(max(b_last.1), argMax(b_last.2, b_last.1)) AS last",
	colCount:     "sum(b_count) AS count",
	colSum:       "if(isFinite(sum(b_sum_plain)), sumKahanIfMerge(b_sum), sum(b_sum_plain)) AS sum",
	colMin:       "if(min(b_min) > max(b_max), nan, min(b_min)) AS min",
	colMax:       "if(min(b_min) > max(b_max), nan, max(b_max)) AS max",
	colResets:    "sum(b_resets) + countIf(prev_in AND b_first.2 < prev_last.2) AS resets",
	colResetDrop: "sum(b_reset_drop) + sumIf(prev_last.2, prev_in AND b_first.2 < prev_last.2) AS reset_drop",
	colChanges: "sum(b_changes) + countIf(prev_in AND b_first.2 != prev_last.2 " +
		"AND NOT (isNaN(b_first.2) AND isNaN(prev_last.2))) AS changes",
	colStaleAt: "max(b_stale_at) AS stale_at",
	colPenult:  "argMax(if(prev_in, prev_last, b_first), b_ms) AS penult",
	colVar:     "varPopStableIfMerge(b_var) AS var",
}
