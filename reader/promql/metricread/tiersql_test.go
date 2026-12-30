package metricread

import (
	"fmt"
	"strings"
	"testing"
)

// rowsOf returns the rows CTE of a pushdown's SQL.
func rowsOf(t *testing.T, sql string) string {
	t.Helper()
	i := strings.Index(sql, "rows AS (")
	j := strings.Index(sql, ") SELECT fingerprint, ")
	if i < 0 || j < 0 {
		t.Fatalf("no rows CTE in %s", sql)
	}
	return sql[i+len("rows AS (") : j]
}

// localSeries is the series filter over the local index for series alive in [fromMs, toMs].
func localSeries(fromMs, toMs int64) string {
	return fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM metric_series WHERE (name = 'x') "+
		"AND last_seen >= fromUnixTimestamp64Milli(%d) AND first_seen <= fromUnixTimestamp64Milli(%d))", fromMs, toMs)
}

// tierBuckets1h merges what a counter function reads of each 1h bucket.
func tierBuckets1h(seriesFromMs, seriesToMs int64) string {
	return "SELECT fingerprint, bucket, " +
		"minIfMerge(first) AS b_first, maxIfMerge(last) AS b_last, sum(count) AS b_count, " +
		"sum(reset_drop) AS b_reset_drop " +
		"FROM metrics_1h " +
		"WHERE " + localSeries(seriesFromMs, seriesToMs) + " " +
		"AND bucket > fromUnixTimestamp64Milli(start_ms - range_ms) " +
		"AND bucket <= fromUnixTimestamp64Milli(end_ms) " +
		"GROUP BY fingerprint, bucket " +
		"HAVING b_count > 0"
}

// tierRows is a counter function's row shape from the 1h tier.
func tierRows(header string, seriesFromMs, seriesToMs int64) string {
	return header +
		"intDiv(end_ms - start_ms, step_ms) + 1 AS n_steps, " +
		"prev_b_ms > 0 AND prev_b_ms > start_ms + k * step_ms - range_ms AS prev_in " +
		"SELECT fingerprint, start_ms + k * step_ms AS t_ms, " +
		"(min(b_first.1), argMin(b_first.2, b_first.1)) AS first, " +
		"(max(b_last.1), argMax(b_last.2, b_last.1)) AS last, " +
		"sum(b_count) AS count, " +
		"sum(b_reset_drop) + sumIf(prev_last.2, prev_in AND b_first.2 < prev_last.2) AS reset_drop " +
		"FROM (SELECT fingerprint, b_first, b_last, b_count, b_reset_drop, " +
		"toUnixTimestamp64Milli(bucket) AS b_ms, " +
		"lagInFrame(b_last) OVER w AS prev_last, " +
		"lagInFrame(b_ms) OVER w AS prev_b_ms, " +
		"greatest(0, if(b_ms >= start_ms, intDiv(b_ms - start_ms + step_ms - 1, step_ms), " +
		"-intDiv(start_ms - b_ms, step_ms))) AS k_min, " +
		"least(n_steps - 1, intDiv(b_ms - w_ms + range_ms - start_ms, step_ms)) AS k_max " +
		"FROM (" + tierBuckets1h(seriesFromMs, seriesToMs) + ") " +
		"WINDOW w AS (PARTITION BY fingerprint ORDER BY bucket ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) " +
		"ARRAY JOIN range(k_min, k_max + 1) AS k " +
		"GROUP BY fingerprint, k " +
		"HAVING count > 0"
}

func TestTierPushdownSQLMergesWholeBucketsAtAnAlignedRead(t *testing.T) {
	grid := Grid{StartMs: 1767225600000, EndMs: 1767232800000, StepMs: 3600000}
	sql := PushdownSQL(Pushdown{Grid: grid, Func: "rate", RangeMs: 7200000, Matchers: probeSelector(), Tier: Tier1h})
	want := tierRows("WITH 1767225600000 AS start_ms, 1767232800000 AS end_ms, 3600000 AS step_ms, "+
		"7200000 AS range_ms, 3600000 AS w_ms, ", 1767216600000, 1767232800000)
	if got := rowsOf(t, sql); got != want {
		t.Errorf("rows\ngot  %s\nwant %s", got, want)
	}
	if !strings.HasPrefix(sql, "WITH rows AS (") || !strings.Contains(sql, "WITH 7200000 AS range_ms, 1 AS is_counter, 1 AS per_second, ") {
		t.Errorf("not evaluated as rate[2h] at the query's own timestamps: %s", sql)
	}
}

func TestTierPushdownSQLSnapsTimestampsAndWidensRanges(t *testing.T) {
	for _, tc := range []struct {
		name      string
		grid      Grid
		rangeMs   int64
		wantRows  string
		wantRange string
		wantStamp string
		series    [2]int64
	}{
		{"12m range at 12m steps", Grid{StartMs: 1767226320000, EndMs: 1767232800000, StepMs: 720000}, 720000,
			"WITH 1767225600000 AS start_ms, 1767232800000 AS end_ms, 3600000 AS step_ms, 3600000 AS range_ms, 3600000 AS w_ms, ",
			"WITH 3600000 AS range_ms, ",
			"WITH 1767226320000 AS start_ms, 720000 AS step_ms, 3600000 AS w_ms, intDiv(1767232800000 - start_ms, step_ms) + 1 AS n_steps ",
			[2]int64{1767220200000, 1767232800000}},
		{"84m range at 2h steps off the grid", Grid{StartMs: 1767227040000, EndMs: 1767248640000, StepMs: 7200000}, 5040000,
			"WITH 1767225600000 AS start_ms, 1767247200000 AS end_ms, 7200000 AS step_ms, 7200000 AS range_ms, 3600000 AS w_ms, ",
			"WITH 7200000 AS range_ms, ",
			"WITH 1767227040000 AS start_ms, 7200000 AS step_ms, 3600000 AS w_ms, intDiv(1767248640000 - start_ms, step_ms) + 1 AS n_steps ",
			[2]int64{1767216600000, 1767247200000}},
		{"instant", Grid{StartMs: 1767230640000, EndMs: 1767230640000}, 7200000,
			"WITH 1767229200000 AS start_ms, 1767229200000 AS end_ms, 1 AS step_ms, 7200000 AS range_ms, 3600000 AS w_ms, ",
			"WITH 7200000 AS range_ms, ",
			"WITH 1767230640000 AS start_ms, 1 AS step_ms, 3600000 AS w_ms, intDiv(1767230640000 - start_ms, step_ms) + 1 AS n_steps ",
			[2]int64{1767220200000, 1767229200000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := PushdownSQL(Pushdown{Grid: tc.grid, Func: "increase", RangeMs: tc.rangeMs, Matchers: probeSelector(), Tier: Tier1h})
			if !strings.HasPrefix(sql, tc.wantStamp) {
				t.Fatalf("not stamped at the query's timestamps: %s", sql)
			}
			const tail = "SELECT fingerprint, start_ms + k * step_ms AS t_ms, value FROM (" +
				"SELECT fingerprint, t_ms AS tier_ms, value FROM (WITH rows AS ("
			if !strings.HasPrefix(sql[len(tc.wantStamp):], tail) {
				t.Errorf("stamp\ngot  %s\nwant %s", sql[len(tc.wantStamp):], tail)
			}
			const join = ")) ARRAY JOIN range(greatest(0, if(tier_ms >= start_ms, " +
				"intDiv(tier_ms - start_ms + step_ms - 1, step_ms), -intDiv(start_ms - tier_ms, step_ms))), " +
				"least(n_steps - 1, intDiv(tier_ms + w_ms - 1 - start_ms, step_ms)) + 1) AS k " +
				"ORDER BY fingerprint, t_ms"
			if !strings.HasSuffix(sql, join) {
				t.Errorf("stamp join\ngot  %s\nwant suffix %s", sql, join)
			}
			if want := tierRows(tc.wantRows, tc.series[0], tc.series[1]); rowsOf(t, sql) != want {
				t.Errorf("rows\ngot  %s\nwant %s", rowsOf(t, sql), want)
			}
			if !strings.Contains(sql, tc.wantRange+"1 AS is_counter, 0 AS per_second") {
				t.Errorf("value not over the widened range %q: %s", tc.wantRange, sql)
			}
		})
	}
}

func TestTierPushdownSQLInstantSelectorReadsTheBucketsLast(t *testing.T) {
	at := int64(1767229200000)
	sql := PushdownSQL(Pushdown{Grid: Grid{StartMs: at, EndMs: at}, RangeMs: 300000, Matchers: probeSelector(), Tier: Tier1h})
	want := "WITH 1767229200000 AS start_ms, 1767229200000 AS end_ms, 1 AS step_ms, 300000 AS lookback_ms " +
		"SELECT fingerprint, toUnixTimestamp64Milli(bucket) AS t_ms, b_last AS last, b_stale_at AS stale_at " +
		"FROM (SELECT fingerprint, bucket, maxIfMerge(last) AS b_last, max(stale_at) AS b_stale_at FROM metrics_1h " +
		"WHERE " + localSeries(1767227100000, 1767229200000) + " " +
		"AND bucket >= fromUnixTimestamp64Milli(start_ms) AND bucket <= fromUnixTimestamp64Milli(end_ms) " +
		"AND (toUnixTimestamp64Milli(bucket) - start_ms) % step_ms = 0 " +
		"GROUP BY fingerprint, bucket) " +
		"WHERE toUnixTimestamp64Milli(last.1) > t_ms - lookback_ms"
	if got := rowsOf(t, sql); got != want {
		t.Errorf("rows\ngot  %s\nwant %s", got, want)
	}
	if points := pointsOf(t, sql); points != "SELECT fingerprint, t_ms, last.2 AS value FROM rows WHERE last.1 > stale_at" {
		t.Errorf("points %s", points)
	}
	if strings.Contains(sql, "SETTINGS") {
		t.Errorf("a tier read carries the raw dedup settings: %s", sql)
	}
}

func TestTierSamplesSQL(t *testing.T) {
	head := "SELECT fingerprint, b_first.1, b_first.2, b_last.1, b_last.2, b_min.1, b_min.2, " +
		"b_max.1, b_max.2, b_resets, b_reset_drop, b_sum, b_stale_at FROM (SELECT fingerprint, bucket, "
	tail := " FROM metrics_1h " +
		"WHERE " + localSeries(1767223800000, 1767232800000) + " " +
		"AND bucket > fromUnixTimestamp64Milli(1767225600000) " +
		"AND bucket < fromUnixTimestamp64Milli(1767236400000) " +
		"GROUP BY fingerprint, bucket) " +
		"ORDER BY fingerprint, bucket"
	const (
		none   = "(toDateTime64(0, 3), 0.) AS b_first, maxIfMerge(last) AS b_last, (toDateTime64(0, 3), 0.) AS b_min, (toDateTime64(0, 3), 0.) AS b_max, "
		noDrop = "toUInt64(0) AS b_resets, 0. AS b_reset_drop, "
	)
	for _, tc := range []struct {
		shape  SampleShape
		merges string
	}{
		{ShapeLast, none + noDrop + "0. AS b_sum, max(stale_at) AS b_stale_at"},
		{ShapeCounter, "minIfMerge(first) AS b_first, maxIfMerge(last) AS b_last, (toDateTime64(0, 3), 0.) AS b_min, " +
			"(toDateTime64(0, 3), 0.) AS b_max, sum(resets) AS b_resets, sum(reset_drop) AS b_reset_drop, 0. AS b_sum, " +
			"max(stale_at) AS b_stale_at"},
		{ShapeExtremes, "minIfMerge(first) AS b_first, maxIfMerge(last) AS b_last, argMinIfMerge(min) AS b_min, " +
			"argMaxIfMerge(max) AS b_max, " + noDrop + "0. AS b_sum, max(stale_at) AS b_stale_at"},
		{ShapeSum, none + noDrop + "if(isFinite(sum(sum_plain)), sumKahanIfMerge(sum), sum(sum_plain)) AS b_sum, " +
			"max(stale_at) AS b_stale_at"},
	} {
		got := TierSamplesSQL(Window{FromMs: 1767225600000, ToMs: 1767232800000}, Tier1h, tc.shape, probeSelector())
		if want := head + tc.merges + tail; got != want {
			t.Errorf("shape %d\ngot  %s\nwant %s", tc.shape, got, want)
		}
	}
}

func TestTierRowShapeCarriesWhatTheFunctionReads(t *testing.T) {
	grid := Grid{StartMs: 1767225600000, EndMs: 1767232800000, StepMs: 3600000}
	sql := PushdownSQL(Pushdown{Grid: grid, Func: "avg_over_time", RangeMs: 7200000, Matchers: probeSelector(), Tier: Tier1h})
	want := "WITH 1767225600000 AS start_ms, 1767232800000 AS end_ms, 3600000 AS step_ms, 7200000 AS range_ms, 3600000 AS w_ms, " +
		"intDiv(end_ms - start_ms, step_ms) + 1 AS n_steps " +
		"SELECT fingerprint, start_ms + k * step_ms AS t_ms, " +
		"sum(b_count) AS count, " +
		"if(isFinite(sum(b_sum_plain)), sumKahanIfMerge(b_sum), sum(b_sum_plain)) AS sum " +
		"FROM (SELECT fingerprint, b_count, b_sum, b_sum_plain, " +
		"toUnixTimestamp64Milli(bucket) AS b_ms, " +
		"greatest(0, if(b_ms >= start_ms, intDiv(b_ms - start_ms + step_ms - 1, step_ms), " +
		"-intDiv(start_ms - b_ms, step_ms))) AS k_min, " +
		"least(n_steps - 1, intDiv(b_ms - w_ms + range_ms - start_ms, step_ms)) AS k_max " +
		"FROM (SELECT fingerprint, bucket, sum(count) AS b_count, sumKahanIfMergeState(sum) AS b_sum, sum(sum_plain) AS b_sum_plain " +
		"FROM metrics_1h " +
		"WHERE " + localSeries(1767216600000, 1767232800000) + " " +
		"AND bucket > fromUnixTimestamp64Milli(start_ms - range_ms) " +
		"AND bucket <= fromUnixTimestamp64Milli(end_ms) " +
		"GROUP BY fingerprint, bucket " +
		"HAVING b_count > 0)) " +
		"ARRAY JOIN range(k_min, k_max + 1) AS k " +
		"GROUP BY fingerprint, k " +
		"HAVING count > 0"
	if got := rowsOf(t, sql); got != want {
		t.Errorf("rows\ngot  %s\nwant %s", got, want)
	}
}
