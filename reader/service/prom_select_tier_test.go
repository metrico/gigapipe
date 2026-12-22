package service

import (
	"database/sql/driver"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/promql/metricread"
	"github.com/metrico/qryn/v5/reader/promql/promql_parser"
	"github.com/metrico/qryn/v5/reader/promql/promql_transpiler"
	"github.com/metrico/qryn/v5/reader/utils/fakeclickhouse"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// routed routes queries with forced as GIGAPIPE_METRICS_READ_TIER.
func routed(forced string) *TierRouting {
	if t, ok := metricread.TierNamed(forced); ok {
		return &TierRouting{Forced: &t}
	}
	return &TierRouting{}
}

func TestSelectReadsASubstituteFromTheTierAndEndsItOnTheQueryGrid(t *testing.T) {
	// The tier SQL stamps each point at the query's own timestamp, one minute apart.
	db := substituteRows([][]driver.Value{{uint64(1), map[string]string{"job": "a"}}},
		[]driver.Value{uint64(1), int64(300000), 1.0},
		[]driver.Value{uint64(1), int64(360000), 1.0},
		[]driver.Value{uint64(1), int64(420000), 2.0})
	expr := parse(t, "__metric_subst__1")
	pushdown := metricread.Pushdown{Grid: metricread.Grid{StartMs: 60000, EndMs: 600000, StepMs: 60000},
		Func: "rate", RangeMs: 60000, Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "x")}}
	expr.Substitutes["__metric_subst__1"] = &promql_parser.Substitute{MetricName: "__metric_subst__1", Pushdown: pushdown}
	got := selectRouted(t, db, routed("1h"), expr,
		&storage.SelectHints{Start: -239999, End: 600000, Step: 60000},
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "__metric_subst__1"))

	want := []point{{300000, math.Float64bits(1)}, {360000, math.Float64bits(1)}, {420000, math.Float64bits(2)},
		{480000, staleMarkerBits}}
	if g := got[`{job="a"}`]; !equalPoints(g, want) {
		t.Errorf("got %v, want %v", g, want)
	}
	pushdown.Tier = metricread.Tier1h
	if q := db.Queries(); !sameQueries(q, metricread.PushdownSQL(pushdown), metricread.PushdownLabelsSQL(pushdown)) {
		t.Errorf("queries = %q, want the pushdown from the 1h tier and its labels", q)
	}
}

// bucketRow is a tier bucket row with first and last, resets and reset drop, and a stale marker.
func bucketRow(first, last int64, firstV, lastV float64, resets uint64, drop float64, staleAt int64) []driver.Value {
	return []driver.Value{uint64(1), ms(first), firstV, ms(last), lastV, ms(0), 0.0, ms(0), 0.0,
		resets, drop, 0.0, ms(staleAt)}
}

// tierStack serves series rows to the series read and bucket rows to the tier read.
func tierStack(series, buckets [][]driver.Value) fakeclickhouse.Handler {
	return func(query string) (fakeclickhouse.Result, error) {
		if !strings.HasPrefix(query, "SELECT fingerprint, any(labels)") {
			return fakeclickhouse.Result{Columns: []string{"fingerprint", "first_ts", "first", "last_ts", "last",
				"min_ts", "min", "max_ts", "max", "resets", "reset_drop", "sum", "stale_at"}, Rows: buckets}, nil
		}
		return fakeclickhouse.Result{Columns: []string{"fingerprint", "label_set"}, Rows: series}, nil
	}
}

func TestSelectHandsTheEngineATiersLastSamplesAndStaleMarkers(t *testing.T) {
	db := fakeclickhouse.New(tierStack(
		[][]driver.Value{{uint64(1), map[string]string{"__name__": "x", "job": "probe"}}},
		[][]driver.Value{
			bucketRow(0, 300000, 0, 17, 0, 0, 0),
			bucketRow(0, 540000, 0, 12, 0, 0, 560000),
		}))
	got := selectRouted(t, db, routed("1h"), parse(t, "x offset 1m"),
		&storage.SelectHints{Start: 1, End: 600000, Step: 60000},
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "x"))

	want := []point{{300000, math.Float64bits(17)}, {540000, math.Float64bits(12)}, {560000, staleMarkerBits}}
	if g := got[`{__name__="x", job="probe"}`]; !equalPoints(g, want) {
		t.Errorf("got %v, want %v", g, want)
	}
	q := db.Queries()
	if len(q) != 2 || !strings.Contains(q[1], " FROM metrics_1h ") || strings.Contains(q[1], "metric_samples") {
		t.Errorf("queries = %q, want the samples read from the 1h tier", q)
	}
}

func TestSelectHandsARateTheTiersFirstLastAndResets(t *testing.T) {
	db := fakeclickhouse.New(tierStack(
		[][]driver.Value{{uint64(1), map[string]string{"__name__": "x", "job": "probe"}}},
		[][]driver.Value{bucketRow(30000, 300000, 4, 2, 1, 9, 0)}))
	got := selectRouted(t, db, routed("1h"), parse(t, "rate(x[5m] offset 1m)"),
		&storage.SelectHints{Start: 1, End: 600000, Step: 60000, Func: "rate", Range: 300000},
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "x"))

	want := []point{{30000, math.Float64bits(4)}, {120000, math.Float64bits(9)}, {210000, math.Float64bits(0)},
		{300000, math.Float64bits(2)}}
	if g := got[`{__name__="x", job="probe"}`]; !equalPoints(g, want) {
		t.Errorf("got %v, want %v", g, want)
	}
	if q := db.Queries(); len(q) != 2 || !strings.Contains(q[1], "sum(reset_drop) AS b_reset_drop") {
		t.Errorf("queries = %q, want the reset drop read", q)
	}
}

func TestSelectReadsTheTierTheQueryIsRoutedTo(t *testing.T) {
	now := time.Now()
	inRaw := now.Add(-48 * time.Hour).Truncate(time.Hour).UnixMilli()
	fortyDaysBack := now.Add(-40 * 24 * time.Hour).Truncate(time.Hour).UnixMilli()
	type read struct {
		grid       metricread.Grid
		earliestMs int64
	}
	readAt := func(startMs, stepMs int64) read {
		return read{metricread.Grid{StartMs: startMs, EndMs: startMs + 12*stepMs, StepMs: stepMs}, startMs - 600000}
	}
	for _, tc := range []struct {
		name    string
		routing *TierRouting
		read    read
		want    string
	}{
		{"no routing reads raw", nil, readAt(fortyDaysBack, 3600000), "metric_samples"},
		{"inside raw", routed(""), readAt(inRaw, 3600000), "metric_samples"},
		{"past raw inside 1h", routed(""), readAt(fortyDaysBack, 60000), "metrics_1h"},
		{"1h forced inside raw", routed("1h"), readAt(inRaw, 60000), "metrics_1h"},
		{"past the 1h tier", routed(""), readAt(60000, 60000), "metrics_1h"},
		{"raw forced past raw", routed("raw"), readAt(60000, 60000), "metric_samples"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := substituteRows(nil)
			expr := parse(t, "__metric_subst__1")
			expr.Substitutes["__metric_subst__1"] = &promql_parser.Substitute{MetricName: "__metric_subst__1",
				Pushdown: metricread.Pushdown{Grid: tc.read.grid, Func: "rate", RangeMs: 300000,
					Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "x")}}}
			expr.EarliestMs = tc.read.earliestMs
			selectRouted(t, db, tc.routing, expr, &storage.SelectHints{Start: tc.read.grid.StartMs, End: tc.read.grid.EndMs},
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "__metric_subst__1"))
			if q := pointsReads(db.Queries()); len(q) != 1 || !strings.Contains(q[0], " FROM "+tc.want+" ") {
				t.Errorf("queries = %q, want a read of %s", q, tc.want)
			}
		})
	}
}

func TestSelectResolvesTheTiersOfTheDatabaseTheQueryRunsAgainst(t *testing.T) {
	fortyDaysBack := time.Now().Add(-40 * 24 * time.Hour).Truncate(time.Hour).UnixMilli()
	grid := metricread.Grid{StartMs: fortyDaysBack, EndMs: fortyDaysBack + 720000, StepMs: 60000}
	for rawDays, want := range map[int]string{0: "metrics_1h", 60: "metric_samples"} {
		db := substituteRows(nil)
		db.MetricsRawDays = rawDays
		expr := parse(t, "__metric_subst__1")
		expr.Substitutes["__metric_subst__1"] = &promql_parser.Substitute{MetricName: "__metric_subst__1",
			Pushdown: metricread.Pushdown{Grid: grid, Func: "rate", RangeMs: 300000,
				Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "x")}}}
		expr.EarliestMs = fortyDaysBack - 600000
		selectRouted(t, db, &TierRouting{}, expr, &storage.SelectHints{Start: grid.StartMs, End: grid.EndMs},
			labels.MustNewMatcher(labels.MatchEqual, "__name__", "__metric_subst__1"))
		if q := pointsReads(db.Queries()); len(q) != 1 || !strings.Contains(q[0], " FROM "+want+" ") {
			t.Errorf("metrics_raw_days %d: queries = %q, want a read of %s", rawDays, q, want)
		}
	}
}

func TestSelectServesAClusterReadPastRawFromThe1hTierThroughTheEngine(t *testing.T) {
	fortyDaysBack := time.Now().Add(-40 * 24 * time.Hour).Truncate(time.Hour).UnixMilli()
	grid := metricread.Grid{StartMs: fortyDaysBack, EndMs: fortyDaysBack + 720000, StepMs: 60000}
	expr, err := promql_transpiler.TranspileExpressionV2(parse(t, "rate(x[5m])"), grid, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(expr.Substitutes) != 0 {
		t.Fatalf("pushed down %v on a cluster", expr.Substitutes)
	}
	db := fakeclickhouse.New(tierStack([][]driver.Value{{uint64(1), map[string]string{"__name__": "x"}}}, nil))
	db.ClusterName = "c"
	selectRouted(t, db, &TierRouting{}, expr,
		&storage.SelectHints{Start: grid.StartMs - 300000, End: grid.EndMs, Step: 60000, Func: "rate", Range: 300000},
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "x"))
	q := db.Queries()
	if len(q) != 2 || !strings.Contains(q[1], "metrics_1h_dist") || strings.Contains(q[1], "metric_samples") {
		t.Errorf("queries = %q, want the engine's samples read from the distributed 1h tier", q)
	}
}
