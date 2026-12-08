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

func quantileRequest(by ...string) *MetricsRequest {
	spans := sql.NewWith(sql.NewSelect().
		Select(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")).
		From(sql.NewRawObject("result")), "metrics_spans")
	return &MetricsRequest{Spans: spans, Fn: "quantile_over_time", Attr: "duration", By: by,
		Quantiles: []float64{0.5, 0.95, 1e-7}, FromNS: 10e9, ToNS: 20e9, StepNS: 1e9, AttrsTable: "attrs"}
}

// A quantile list is one quantiles() over the spans, in seconds, with no log2 buckets.
func TestQuantileListIsOneAggregate(t *testing.T) {
	for name, build := range map[string]func(*MetricsRequest) (sql.ISelect, []string, error){
		"range": BuildMetricsRangeQuery, "instant": BuildMetricsInstantQuery,
	} {
		t.Run(name, func(t *testing.T) {
			q, labels, err := build(quantileRequest("name", ".x"))
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(labels, ","); got != "name,.x" {
				t.Errorf("labels %s", got)
			}
			res := render(t, q)
			if !strings.Contains(res, "arrayMap(x -> x / 1e9, quantiles(0.5, 0.95, 1e-07)(main.duration_ns))") {
				t.Errorf("no quantile list in seconds:\n%s", res)
			}
			if n := strings.Count(res, "quantiles("); n != 1 {
				t.Errorf("%d quantiles():\n%s", n, res)
			}
			if strings.Contains(res, "log2") {
				t.Errorf("has log2 buckets:\n%s", res)
			}
		})
	}
}

// The range statement also computes the list over the whole query.
func TestQuantileRangeCarriesAQueryWideRow(t *testing.T) {
	q, _, err := BuildMetricsRangeQuery(quantileRequest("name", ".x"))
	if err != nil {
		t.Fatal(err)
	}
	res := render(t, q)
	if !strings.Contains(res, "GROUP BY GROUPING SETS ((ts, by_0, by_custom_0), ())") {
		t.Errorf("no query-wide grouping set:\n%s", res)
	}
	if !regexp.MustCompile(`value, grouping\(ts\) as query_wide, main\.name as by_0`).MatchString(res) {
		t.Errorf("no query-wide marker before the by columns:\n%s", res)
	}
	if strings.Contains(res, "WITH TOTALS") {
		t.Errorf("uses totals:\n%s", res)
	}
}

func TestOnlyQuantileRangeHasAQueryWideRow(t *testing.T) {
	instant, _, err := BuildMetricsInstantQuery(quantileRequest("name"))
	if err != nil {
		t.Fatal(err)
	}
	rateReq := quantileRequest("name")
	rateReq.Fn, rateReq.Attr, rateReq.Quantiles = "rate", "", nil
	rate, _, err := BuildMetricsRangeQuery(rateReq)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []sql.ISelect{instant, rate} {
		if res := render(t, q); strings.Contains(res, "GROUPING SETS") || strings.Contains(res, "query_wide") {
			t.Errorf("query-wide row:\n%s", res)
		}
	}
}

// quantileStatements renders the range and instant statements of a lone `{}`
// quantile query, which read the traces rows as stored.
func quantileStatements(t *testing.T, query string, cluster bool) (series, instant string) {
	t.Helper()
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
	q, err := traceql_ir.Parse(query)
	require.NoError(t, err, query)
	req := MetricsRequest{Fn: q.Metrics.Fn, Attr: q.Metrics.Attr, By: q.Metrics.By, Quantiles: q.Metrics.Quantiles,
		FromNS: ctx.From.UnixNano(), ToNS: ctx.To.UnixNano(), StepNS: 30e9, AttrsTable: ctx.TracesAttrsDistTable}
	plan, err := ct.PlanMetrics(q, func(spans *sql.With) (sql.ISelect, error) {
		r := req
		r.Spans = spans
		sel, _, err := BuildMetricsRangeQuery(&r)
		return sel, err
	})
	require.NoError(t, err, query)
	draw := func(p shared.SQLRequestPlanner, err error) string {
		require.NoError(t, err, query)
		stmt, err := p.Process(ctx)
		require.NoError(t, err, query)
		return render(t, stmt)
	}
	var labels []string
	return draw(RangeSeries(plan, req, &labels)), draw(InstantSeries(plan, req, &labels))
}

// requireReadsTheRows checks that stmt reads the traces rows as stored, with no
// span-pair group, no distinct count and no setting.
func requireReadsTheRows(t *testing.T, stmt, table, query string) {
	t.Helper()
	require.Contains(t, stmt, "FROM "+table+" as main", query)
	require.NotContains(t, stmt, "cityHash64(main.trace_id", query)
	require.NotContains(t, stmt, "uniqExact", query)
	require.NotContains(t, stmt, "metrics_spans", query)
	require.NotContains(t, stmt, "SETTINGS", query)
	require.NotRegexp(t, regexp.MustCompile(`GROUP BY traces\.trace_id, traces\.span_id`), stmt, query)
}

// An instant quantile list reads the rows into one array per group.
func TestEverySpanInstantQuantileListReadsTheRows(t *testing.T) {
	query := `{} | quantile_over_time(duration, .5, .9) by (name)`
	_, got := quantileStatements(t, query, true)
	requireReadsTheRows(t, got, "tempo_traces_dist", query)
	require.Contains(t, got, "arrayMap(x -> x / 1e9, quantiles(0.5, 0.9)(main.duration_ns)) as value, main.name as by_0")
	require.True(t, strings.HasSuffix(got, "GROUP BY by_0"), got)
}

// A range quantile of one level reads the rows with no query-wide row.
func TestEverySpanRangeQuantileReadsTheRows(t *testing.T) {
	query := `{} | quantile_over_time(duration, 0.5) by (name)`
	got, _ := quantileStatements(t, query, true)
	requireReadsTheRows(t, got, "tempo_traces_dist", query)
	require.NotContains(t, got, "query_wide")
	require.NotContains(t, got, "GROUPING SETS")
	require.Contains(t, got, "GROUP BY ts, by_0 ORDER BY ts")

	single, _ := quantileStatements(t, query, false)
	requireReadsTheRows(t, single, "tempo_traces", query)
	require.NotContains(t, single, "query_wide")
}

// A range quantile of two or more levels reads the rows and adds a query-wide row.
func TestEverySpanRangeQuantilesReadTheRowsWithAQueryWideRow(t *testing.T) {
	query := `{} | quantile_over_time(duration, .5, .9) by (name)`
	got, _ := quantileStatements(t, query, true)
	requireReadsTheRows(t, got, "tempo_traces_dist", query)
	require.Contains(t, got, "FROM tempo_traces_dist as main")
	require.Contains(t, got, "grouping(ts) as query_wide, main.name as by_0")
	require.Contains(t, got, "GROUP BY GROUPING SETS ((ts, by_0), ())")
}

// A quantile of one level is a quantiles() of one level, read from the rows
// in both statements, under an intrinsic or a custom by.
func TestEverySpanSingleQuantileIsAListOfOne(t *testing.T) {
	for _, tc := range []struct{ query, value string }{
		{`{} | quantile_over_time(duration, 0.5) by (name)`, `arrayMap(x -> x / 1e9, quantiles(0.5)(main.duration_ns)) as value, main.name as by_0`},
		{`{} | quantile_over_time(duration, 0.9) by (name)`, `arrayMap(x -> x / 1e9, quantiles(0.9)(main.duration_ns)) as value, main.name as by_0`},
		{`{} | quantile_over_time(duration, 0.5) by (.a)`, `arrayMap(x -> x / 1e9, quantiles(0.5)(main.duration_ns)) as value`},
	} {
		for _, cluster := range []bool{false, true} {
			table := map[bool]string{false: "tempo_traces", true: "tempo_traces_dist"}[cluster]
			series, instant := quantileStatements(t, tc.query, cluster)
			for _, stmt := range []string{series, instant} {
				requireReadsTheRows(t, stmt, table, tc.query)
				require.Contains(t, stmt, tc.value, tc.query)
			}
		}
	}
}
