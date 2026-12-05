package tempo

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	ct "github.com/metrico/qryn/v5/reader/traceql/traceql_transpiler/clickhouse_transpiler"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
	"github.com/stretchr/testify/require"
)

func everySpanContext(cluster bool) *shared.PlannerContext {
	ctx := &shared.PlannerContext{
		IsCluster: cluster,
		From:      time.Unix(86390, 0).UTC(), To: time.Unix(86410, 0).UTC(),
		TracesTable: "tempo_traces", TracesDistTable: "tempo_traces_dist",
		TracesAttrsTable: "tempo_traces_attrs_gin", TracesAttrsDistTable: "tempo_traces_attrs_gin_dist",
	}
	if !cluster {
		ctx.TracesDistTable = ctx.TracesTable
		ctx.TracesAttrsDistTable = ctx.TracesAttrsTable
	}
	return ctx
}

// everySpanStatements are the statements of a query: series, instant, exemplars.
type everySpanStatements struct {
	series, instant, exemplars string
}

func renderEverySpan(t *testing.T, query string, cluster bool) everySpanStatements {
	t.Helper()
	ctx := everySpanContext(cluster)
	q, err := traceql_ir.Parse(query)
	require.NoError(t, err, query)
	attrs := ctx.TracesAttrsTable
	if cluster {
		attrs = ctx.TracesAttrsDistTable
	}
	req := MetricsRequest{Fn: q.Metrics.Fn, Attr: q.Metrics.Attr, By: q.Metrics.By, Quantiles: q.Metrics.Quantiles,
		FromNS: ctx.From.UnixNano(), ToNS: ctx.To.UnixNano(), StepNS: 30e9, AttrsTable: attrs}
	plan, err := ct.PlanMetrics(q, func(spans *sql.With) (sql.ISelect, error) {
		r := req
		r.Spans = spans
		if req.Fn == "histogram_over_time" {
			return BuildHistogramRangeQuery(&r)
		}
		sel, _, err := BuildMetricsRangeQuery(&r)
		return sel, err
	})
	require.NoError(t, err, query)
	draw := func(p shared.SQLRequestPlanner) string {
		stmt, err := p.Process(ctx)
		require.NoError(t, err, query)
		return render(t, stmt)
	}
	var labels []string
	var res everySpanStatements
	if req.Fn == "histogram_over_time" {
		series, err := HistogramRange(plan, req)
		require.NoError(t, err, query)
		res.series = draw(series)
		ex, err := HistogramExemplars(plan, req)
		require.NoError(t, err, query)
		res.exemplars = draw(ex)
		return res
	}
	series, err := RangeSeries(plan, req, &labels)
	require.NoError(t, err, query)
	res.series = draw(series)
	instant, err := InstantSeries(plan, req, &labels)
	require.NoError(t, err, query)
	res.instant = draw(instant)
	ex, err := GenericExemplars(plan, req, &labels)
	require.NoError(t, err, query)
	res.exemplars = draw(ex)
	return res
}

var groupedByPair = regexp.MustCompile(`GROUP BY traces\.trace_id, traces\.span_id`)

// requireReadsTheRows checks that stmt reads the traces rows as stored, with no
// span-pair group, no distinct count and no setting.
func requireReadsTheRows(t *testing.T, stmt, table, query string) {
	t.Helper()
	require.Contains(t, stmt, "FROM "+table+" as main", query)
	require.NotContains(t, stmt, "cityHash64(main.trace_id", query)
	require.NotContains(t, stmt, "uniqExact", query)
	require.NotContains(t, stmt, "metrics_spans", query)
	require.NotContains(t, stmt, "SETTINGS", query)
	require.NotRegexp(t, groupedByPair, stmt, query)
}

// A lone `{}` count counts the rows as stored, per bucket, in (from, to].
func TestEverySpanCountsReadTheRows(t *testing.T) {
	for _, tc := range []struct{ query, value, group string }{
		{`{} | rate()`, `toFloat64(count(*)) / 30.000000 as value`, `GROUP BY ts ORDER BY ts`},
		{`({}) | rate()`, `toFloat64(count(*)) / 30.000000 as value`, `GROUP BY ts ORDER BY ts`},
		{`{} | select(.b) | rate()`, `toFloat64(count(*)) / 30.000000 as value`, `GROUP BY ts ORDER BY ts`},
		{`{} | count_over_time()`, `count(*) as value`, `GROUP BY ts ORDER BY ts`},
		{`{} | rate() by (name)`, `toFloat64(count(*)) / 30.000000 as value, main.name as by_0`, `GROUP BY ts, by_0 ORDER BY ts`},
		{`{} | histogram_over_time(duration)`, `as bucket_ns, count(*) as cnt`, `GROUP BY ts, bucket_ns ORDER BY ts`},
	} {
		for _, cluster := range []bool{false, true} {
			table := map[bool]string{false: "tempo_traces", true: "tempo_traces_dist"}[cluster]
			got := renderEverySpan(t, tc.query, cluster).series
			requireReadsTheRows(t, got, table, tc.query)
			require.Contains(t, got, tc.value, tc.query)
			require.Contains(t, got, tc.group, tc.query)
			require.Contains(t, got, "(main.timestamp_ns) > (86390000000000)", tc.query)
			require.Contains(t, got, "(main.timestamp_ns) <= (86410000000000)", tc.query)
		}
	}
}

// A sample hashes the rows by span.
func TestEverySpanSamplesTheRowsBySpan(t *testing.T) {
	got := renderEverySpan(t, `{} | count_over_time() with(sample=0.5)`, false).series
	require.Contains(t, got, "cityHash64(main.span_id) < 9223372036854775808")
	require.NotRegexp(t, groupedByPair, got)
}

// The window is an instant count's one bucket.
func TestEverySpanInstantCountHasNoBucket(t *testing.T) {
	got := renderEverySpan(t, `{} | rate() by (name)`, true).instant
	requireReadsTheRows(t, got, "tempo_traces_dist", "instant rate by name")
	require.Contains(t, got, "toFloat64(count(*)) / 20.000000 as value, main.name as by_0")
	require.NotContains(t, got, "intDiv")
	require.True(t, strings.HasSuffix(got, "GROUP BY by_0"), got)

	got = renderEverySpan(t, `{} | count_over_time()`, true).instant
	requireReadsTheRows(t, got, "tempo_traces_dist", "instant count")
	require.Contains(t, got, "SELECT count(*) as value FROM")
	require.NotContains(t, got, "GROUP BY")

	got = renderEverySpan(t, `{} | quantile_over_time(duration, 0.9) by (name)`, true).instant
	requireReadsTheRows(t, got, "tempo_traces_dist", "instant quantile")
	require.Contains(t, got, "arrayMap(x -> x / 1e9, quantiles(0.9)(main.duration_ns)) as value, main.name as by_0")
	require.True(t, strings.HasSuffix(got, "GROUP BY by_0"), got)
}

// Any other pipeline keeps the grouped read.
func TestSelectorsKeepTheGroupedRead(t *testing.T) {
	for _, query := range []string{
		`{.a = "1"} | rate()`,
		`{} | {.a = "1"} | rate()`,
		`{true} | rate()`,
		`{duration > 1s} | rate()`,
	} {
		got := renderEverySpan(t, query, true).series
		require.Contains(t, got, "metrics_spans", query)
		require.Regexp(t, groupedByPair, got, query)
	}
}

// A lone `{}` takes exemplars straight from the rows.
func TestEverySpanExemplarsReadTheRows(t *testing.T) {
	for _, query := range []string{`{} | rate()`, `{} | rate() by (name)`, `{} | quantile_over_time(duration, 0.5)`,
		`{} | histogram_over_time(duration)`} {
		got := renderEverySpan(t, query, true).exemplars
		require.Contains(t, got, "FROM tempo_traces_dist as main", query)
		require.Contains(t, got, "any((lower(hex(main.trace_id))", query)
		require.NotContains(t, got, "metrics_spans", query)
		require.NotContains(t, got, "SETTINGS", query)

		single := renderEverySpan(t, query, false).exemplars
		require.Contains(t, single, "FROM tempo_traces as main", query)
	}
}

// Value functions read the rows as stored, a range quantile included.
func TestEverySpanValuesReadTheRows(t *testing.T) {
	for _, tc := range []struct{ query, value string }{
		{`{} | min_over_time(duration)`, `min(main.duration_ns) / 1e9 as value`},
		{`{} | max_over_time(duration) by (name)`, `max(main.duration_ns) / 1e9 as value, main.name as by_0`},
		{`{} | avg_over_time(duration)`, `avg(main.duration_ns) / 1e9 as value`},
		{`{} | sum_over_time(duration)`, `sum(main.duration_ns) / 1e9 as value`},
		{`{} | avg_over_time(duration) by (name, resource.service.name)`, `avg(main.duration_ns) / 1e9 as value, main.name as by_0, main.service_name as by_1`},
		{`{} | quantile_over_time(duration, 0.5) by (name)`, `arrayMap(x -> x / 1e9, quantiles(0.5)(main.duration_ns)) as value, main.name as by_0`},
	} {
		for _, cluster := range []bool{false, true} {
			table := map[bool]string{false: "tempo_traces", true: "tempo_traces_dist"}[cluster]
			got := renderEverySpan(t, tc.query, cluster)
			for _, stmt := range []string{got.series, got.instant} {
				requireReadsTheRows(t, stmt, table, tc.query)
				require.Contains(t, stmt, tc.value, tc.query)
			}
		}
	}
}

// An instant quantile list reads the rows into one array per group.
func TestEverySpanInstantQuantileListReadsTheRows(t *testing.T) {
	query := `{} | quantile_over_time(duration, .5, .9) by (name)`
	got := renderEverySpan(t, query, true).instant
	requireReadsTheRows(t, got, "tempo_traces_dist", query)
	require.Contains(t, got, "arrayMap(x -> x / 1e9, quantiles(0.5, 0.9)(main.duration_ns)) as value, main.name as by_0")
	require.True(t, strings.HasSuffix(got, "GROUP BY by_0"), got)
}

// A range quantile of one level reads the rows with no query-wide row.
func TestEverySpanRangeQuantileReadsTheRows(t *testing.T) {
	query := `{} | quantile_over_time(duration, 0.5) by (name)`
	got := renderEverySpan(t, query, true).series
	requireReadsTheRows(t, got, "tempo_traces_dist", query)
	require.NotContains(t, got, "query_wide")
	require.NotContains(t, got, "GROUPING SETS")
	require.Contains(t, got, "GROUP BY ts, by_0 ORDER BY ts")

	single := renderEverySpan(t, query, false).series
	requireReadsTheRows(t, single, "tempo_traces", query)
	require.NotContains(t, single, "query_wide")
}

// A range quantile of two or more levels reads the rows and adds a query-wide row.
func TestEverySpanRangeQuantilesReadTheRowsWithAQueryWideRow(t *testing.T) {
	query := `{} | quantile_over_time(duration, .5, .9) by (name)`
	got := renderEverySpan(t, query, true).series
	requireReadsTheRows(t, got, "tempo_traces_dist", query)
	require.Contains(t, got, "FROM tempo_traces_dist as main")
	require.Contains(t, got, "grouping(ts) as query_wide, main.name as by_0")
	require.Contains(t, got, "GROUP BY GROUPING SETS ((ts, by_0), ())")
}

// Under a custom by-label a lone `{}` reads the rows as stored and pivots the
// attributes once, GLOBAL over a Distributed read.
func TestEverySpanValuesReadTheRowsUnderCustomBy(t *testing.T) {
	for _, tc := range []struct{ query, value string }{
		{`{} | rate() by (.a)`, `toFloat64(count(*)) / `},
		{`{} | count_over_time() by (.a, name)`, `count(*) as value, main.name as by_1, by_attrs.by_lbl_0 as by_custom_0`},
		{`{} | avg_over_time(duration) by (.a)`, `avg(main.duration_ns) / 1e9 as value, by_attrs.by_lbl_0 as by_custom_0`},
		{`{} | sum_over_time(duration) by (.a, name)`, `sum(main.duration_ns) / 1e9 as value, main.name as by_1, by_attrs.by_lbl_0 as by_custom_0`},
		{`{} | quantile_over_time(duration, 0.5) by (.a)`, `arrayMap(x -> x / 1e9, quantiles(0.5)(main.duration_ns)) as value`},
	} {
		got := renderEverySpan(t, tc.query, true)
		for _, stmt := range []string{got.series, got.instant} {
			requireReadsTheRows(t, stmt, "tempo_traces_dist", tc.query)
			require.Contains(t, stmt, tc.value, tc.query)
			require.Contains(t, stmt, "FROM tempo_traces_attrs_gin_dist FINAL", tc.query)
			require.Contains(t, stmt, "GLOBAL LEFT JOIN by_attrs as by_attrs ON", tc.query)
		}
		require.Contains(t, got.exemplars, "GLOBAL LEFT JOIN by_attrs as by_attrs ON", tc.query)
		single := renderEverySpan(t, tc.query, false)
		for _, stmt := range []string{single.series, single.instant, single.exemplars} {
			require.Contains(t, stmt, "FROM tempo_traces as main", tc.query)
			require.Contains(t, stmt, "FROM tempo_traces_attrs_gin FINAL", tc.query)
			require.Contains(t, stmt, " LEFT JOIN by_attrs as by_attrs ON", tc.query)
			require.NotContains(t, stmt, "GLOBAL", tc.query)
		}
	}
}
