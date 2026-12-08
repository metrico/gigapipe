package clickhouse_transpiler

import (
	"testing"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
)

// Field-expression errors surface when planning search, metrics and autocomplete.
func TestFieldExpressionErrors(t *testing.T) {
	for _, c := range []struct{ query, err string }{
		{`{.a + 1}`, "span filter field expressions must resolve to a boolean: { .a + 1 }"},
		{`{status = "error"}`, `binary operations must operate on the same type: status = "error" (use status = error)`},
		{`{kind > server}`, "illegal operation for the given types: kind > server (kind compares with = or != against unspecified, internal, server, client, producer, consumer)"},
		{`{.a = .b && span:id = "x"}`, "unsupported attribute span:id"},
		{`{nestedSetLeft > .a}`, "unsupported attribute nestedSetLeft"},
		{`{} | avg(.a > 1) > 1`, "aggregate field expressions must resolve to a number type: avg(.a > 1)"},
		{`{} | avg(2) > 1`, "aggregate field expressions must reference the span: avg(2)"},
	} {
		t.Run(c.query, func(t *testing.T) {
			q := mustParseQuery(t, c.query)
			plan, err := Plan(q)
			if err == nil {
				_, err = plan.Process(testPlannerContext(3))
			}
			if err == nil || err.Error() != c.err {
				t.Errorf("search error = %v, want %s", err, c.err)
			}
			metrics, err := PlanMetrics(q, countSpans)
			if err == nil {
				_, err = metrics.Metrics.Process(testPlannerContext(3))
			}
			if err == nil || err.Error() != c.err {
				t.Errorf("metrics error = %v, want %s", err, c.err)
			}
			plan, err = PlanTagsV2(q)
			if err == nil {
				_, err = plan.Process(testPlannerContext(3))
			}
			if err == nil || err.Error() != c.err {
				t.Errorf("tags error = %v, want %s", err, c.err)
			}
		})
	}
}

func mustParseQuery(t *testing.T, query string) *traceql_ir.Query {
	t.Helper()
	q, err := traceql_ir.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	return q
}
