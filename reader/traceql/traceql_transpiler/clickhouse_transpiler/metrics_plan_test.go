package clickhouse_transpiler

import (
	"slices"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// countSpans is a metrics build that counts its spans.
func countSpans(spans *sql.With) (sql.ISelect, error) {
	return sql.NewSelect().
		With(spans).
		Select(sql.NewSimpleCol("count()", "value")).
		From(sql.NewWithRef(spans)), nil
}

func planMetrics(t *testing.T, query string) *MetricsPlan {
	t.Helper()
	q, err := traceql_ir.Parse(query + " | rate()")
	if err != nil {
		t.Fatal(err)
	}
	if q.Metrics == nil {
		t.Fatalf("%s | rate() has no metrics function", query)
	}
	plan, err := PlanMetrics(q, countSpans)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

// metricsResult unwraps a metrics plan down to its evaluated expression: nil
// for a read that filters its spans itself. A plan with an ids statement
// evaluates it there, and its metrics statement reads only the ids.
func metricsResult(t *testing.T, plan *MetricsPlan) (structural bool, expr shared.SQLRequestPlanner) {
	t.Helper()
	m, ok := plan.Metrics.(*metricsPlanner)
	if s, isGate := plan.Metrics.(*StructuralQueryPlanner); isGate {
		structural = true
		m, ok = s.Main.(*metricsPlanner)
	}
	if !ok {
		t.Fatalf("metrics plan is %T", plan.Metrics)
	}
	if m.Spans.OnePass != nil {
		return structural, nil
	}
	if plan.Ids == nil {
		return structural, m.Spans.Result
	}
	if structural || m.Spans.Result != nil || m.Spans.Ids != plan.Ids.Table {
		t.Fatalf("metrics statement of a plan with ids evaluates its spans itself")
	}
	ids := plan.Ids.Statement
	if s, isGate := ids.(*StructuralQueryPlanner); isGate {
		structural = true
		ids = s.Main
	}
	spanIds, ok := ids.(*spanIdsPlanner)
	if !ok {
		t.Fatalf("ids statement is %T", ids)
	}
	return structural, spanIds.Result
}

// Metrics count the spans search returns: the same evaluated expression. A
// query the read filters itself has no expression of its own.
func TestMetricsReadTheSearchResultSpans(t *testing.T) {
	for _, query := range searchQueries {
		if query == `{}` {
			continue
		}
		t.Run(query, func(t *testing.T) {
			structural, expr := metricsResult(t, planMetrics(t, query))
			if expr == nil {
				return
			}
			_, searchExpr := searchStages(t, planSearch(t, query))
			if got, want := describePlan(t, expr), describePlan(t, searchExpr); got != want {
				t.Errorf("metrics plan %s, search plan %s", got, want)
			}
			if structural != slices.Contains(structuralQueries, query) {
				t.Errorf("structural gate = %v", structural)
			}
		})
	}
	if _, expr := metricsResult(t, planMetrics(t, `{}`)); expr != nil {
		t.Errorf("{} | rate() reads %s, want every span in range", describePlan(t, expr))
	}
}
