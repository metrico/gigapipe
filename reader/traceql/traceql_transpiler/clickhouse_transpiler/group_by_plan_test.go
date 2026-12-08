package clickhouse_transpiler

import (
	"testing"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
)

func TestGroupingPlanErrors(t *testing.T) {
	const grouped = "spanset operators are not supported for multiple spansets per trace. consider using coalesce()"
	for _, c := range []struct{ query, err string }{
		{`{.a = 1} | by(.b) | {.c = 2} >> {.d = 3}`, grouped},
		{`{.a = 1} | by(.b) | {.c = 2} && {.d = 3}`, grouped},
		{`({.a = 1} | by(.b)) || {.c = 2}`, grouped},
		{`{.c = 2} ~ ({.a = 1} | by(.b) | count() > 1)`, grouped},
		{`{.a = 1} | by(1)`, "grouping field expressions must reference the span: by(1)"},
		{`{.a = 1} | by(status = "x")`, `binary operations must operate on the same type: status = "x" (status compares with = or != against error, ok, unset)`},
		{`{.a = 1} | by(span:id)`, "unsupported attribute span:id"},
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
