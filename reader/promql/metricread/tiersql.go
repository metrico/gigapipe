package metricread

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
