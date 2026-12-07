package clickhouse_transpiler

import (
	"testing"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
)

func TestScalarFilterLiterals(t *testing.T) {
	for _, c := range []struct{ query, want string }{
		{`{} | count() >= 3`, `{}|count() >= 3`},
		{`{} | count() = 2.5`, `{}|count() = 2.5`},
		{`{} | avg(duration) > 1.5ms`, `{}|avg(duration) > 1.5e+06`},
		{`{} | avg(duration) > 5`, `{}|avg(duration) > 5`},
		{`{} | sum(.a) < -2s`, `{}|sum(.a) < -2e+09`},
	} {
		t.Run(c.query, func(t *testing.T) {
			_, expr := searchStages(t, planSearch(t, c.query))
			if got := describePlan(t, expr); got != c.want {
				t.Errorf("plan = %s, want %s", got, c.want)
			}
		})
	}
}

func TestScalarFilterErrors(t *testing.T) {
	for _, c := range []struct{ query, err string }{
		{`{} | 2 < count()`, "scalar filter lhs of type (%v) not yet supported"},
		{`{} | sum(.a) + 1 > 0`, "scalar filter lhs of type (%v) not yet supported"},
		{`{} | count() / (sum(.n) - sum(.n)) > 0`, "scalar filter lhs of type (%v) not yet supported"},
		{`{} | count() > count()`, "scalar filter rhs of type (%v) not yet supported"},
		{`{} | count() > 1 + 2`, "scalar filter rhs of type (%v) not yet supported"},
		{`{} | avg(status) > 1`, "aggregate field expressions must resolve to a number type: avg(status)"},
		{`{} | sum(name) > 1`, "aggregate field expressions must resolve to a number type: sum(name)"},
		{`{} | max(span:kind) > 1`, "aggregate field expressions must resolve to a number type: max(span:kind)"},
		{`{} | 1 < avg(rootServiceName) + 1`, "aggregate field expressions must resolve to a number type: avg(rootServiceName)"},
		{`({} | min(statusMessage) > 1) && {.a = 1}`, "aggregate field expressions must resolve to a number type: min(statusMessage)"},
		{`{} | count() > 1 | avg(span:childCount) > 1`, "unsupported attribute span:childCount"},
		{`{} | max(nestedSetLeft) > 1`, "unsupported attribute nestedSetLeft"},
	} {
		t.Run(c.query, func(t *testing.T) {
			q, err := traceql_ir.Parse(c.query)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := Plan(q); err == nil || err.Error() != c.err {
				t.Errorf("Plan error = %v, want %s", err, c.err)
			}
			if _, err := PlanMetrics(q, countSpans); err == nil || err.Error() != c.err {
				t.Errorf("PlanMetrics error = %v, want %s", err, c.err)
			}
			if _, err := PlanTagsV2(q); err == nil || err.Error() != c.err {
				t.Errorf("PlanTagsV2 error = %v, want %s", err, c.err)
			}
		})
	}
}

// Metrics count the spans of the traces that pass a scalar filter.
func TestScalarFiltersGateMetrics(t *testing.T) {
	_, expr := metricsResult(t, planMetrics(t, `{.a = 1} >> {.b = 2} | count() > 2`))
	if got := describePlan(t, expr); got != `>>({.a},{.b})|count() > 2` {
		t.Errorf("metrics plan = %s", got)
	}
}
