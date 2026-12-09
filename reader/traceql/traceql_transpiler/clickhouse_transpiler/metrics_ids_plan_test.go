package clickhouse_transpiler

import (
	"strconv"
	"strings"
	"testing"
	"time"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// A query relating spans across a trace lists its result spans in an ids
// statement; its metrics statement reads them from the external table only.
// Other queries keep one statement.
func TestWholeTraceMetricsReadIdsFirst(t *testing.T) {
	for _, c := range []struct {
		query string
		ids   bool
	}{
		{`{.a = 1} >> {.b = 2}`, true},
		{`{.a = 1} && {.b = 2}`, true},
		{`{.a = 1} | count() > 2`, true},
		{`{.a = 1} >> {.b = 2} | rate() by (nestedSetParent)`, true},
		{`{.a = 1}`, false},
		{`{nestedSetParent < 0}`, false},
		{`{}`, false},
	} {
		t.Run(c.query, func(t *testing.T) {
			q, err := traceql_ir.Parse(c.query)
			if err != nil {
				t.Fatal(err)
			}
			if q.Metrics == nil {
				q, err = traceql_ir.Parse(c.query + " | rate()")
				if err != nil {
					t.Fatal(err)
				}
			}
			plan, err := PlanMetrics(q, countSpans)
			if err != nil {
				t.Fatal(err)
			}
			if (plan.Ids != nil) != c.ids {
				t.Fatalf("ids statement = %v, want %v", plan.Ids != nil, c.ids)
			}
			metrics := renderPlan(t, plan.Metrics, testPlannerContext(3))
			if !c.ids {
				if strings.Contains(metrics, MetricsResultTable) {
					t.Errorf("metrics statement reads %s:\n%s", MetricsResultTable, metrics)
				}
				return
			}
			ids := renderPlan(t, plan.Ids.Statement, testPlannerContext(3))
			if strings.Contains(ids, MetricsResultTable) || !strings.Contains(ids, "groupUniqArray(span_id)") {
				t.Errorf("ids statement:\n%s", ids)
			}
			for _, s := range []string{"FROM " + MetricsResultTable, "traces.trace_id IN", "left semi"} {
				if !strings.Contains(metrics, s) {
					t.Errorf("metrics statement lacks %q:\n%s", s, metrics)
				}
			}
			if strings.Contains(metrics, "tempo_traces_attrs_gin") || strings.Contains(metrics, "enable_analyzer") {
				t.Errorf("metrics statement evaluates the query:\n%s", metrics)
			}
		})
	}
}

// compare() over a whole-trace query lists its baseline over the baseline
// window; its selection, a lone filter, stays in the compare statement.
func TestWholeTraceCompareReadsBaselineIds(t *testing.T) {
	q, err := traceql_ir.Parse(`{.a = 1} >> {.b = 2} | compare({.c = 3})`)
	if err != nil {
		t.Fatal(err)
	}
	from, to := time.Unix(1000, 0), time.Unix(2000, 0)
	plan, err := PlanCompare(q, q.Metrics.Compare.Filter, from, to,
		func(baseline, selection *sql.With) (sql.ISelect, error) {
			return sql.NewSelect().With(baseline, selection).Select(sql.NewRawObject("1")).
				From(sql.NewWithRef(baseline)), nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Ids == nil {
		t.Fatal("no ids statement")
	}
	ctx := testPlannerContext(3)
	ids := renderPlan(t, plan.Ids.Statement, ctx)
	if !strings.Contains(ids, "1000") || strings.Contains(ids, strconv.FormatInt(ctx.From.UnixNano(), 10)) {
		t.Errorf("ids statement is not over the baseline window:\n%s", ids)
	}
	cmp := renderPlan(t, plan.Metrics, testPlannerContext(3))
	if !strings.Contains(cmp, "FROM "+MetricsResultTable) || strings.Contains(cmp, "enable_analyzer") {
		t.Errorf("compare statement:\n%s", cmp)
	}
	if !strings.Contains(cmp, "'c'") {
		t.Errorf("compare statement lacks the selection:\n%s", cmp)
	}
}

// On a cluster the metrics statement sends the ids to the shards.
func TestWholeTraceMetricsOnClusterSendIdsGlobally(t *testing.T) {
	q, err := traceql_ir.Parse(`{.a = 1} >> {.b = 2} | rate() by (nestedSetParent)`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := PlanMetrics(q, countSpans)
	if err != nil {
		t.Fatal(err)
	}
	ctx := testPlannerContext(3)
	ctx.IsCluster = true
	metrics := renderPlan(t, plan.Metrics, ctx)
	for _, s := range []string{"traces.trace_id GLOBAL IN", "global left semi", "ns.trace_id GLOBAL IN", "tempo_traces_dist"} {
		if !strings.Contains(metrics, s) {
			t.Errorf("metrics statement lacks %q:\n%s", s, metrics)
		}
	}
}
