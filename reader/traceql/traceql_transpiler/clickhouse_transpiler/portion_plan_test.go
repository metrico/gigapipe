package clickhouse_transpiler

import (
	"testing"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
)

// A query the attrless plan reads estimates like that plan, select() stages aside.
func TestEstimateFollowsAttrlessPlan(t *testing.T) {
	for _, tc := range []struct {
		query    string
		attrless bool
	}{
		{`{}`, true},
		{`({})`, true},
		{`{} | select(.x)`, true},
		{`({}) | select(.x)`, true},
		{`{} | select(.x) | select(.y)`, true},
		{`{.a} | select(.x)`, false},
		{`{} | count() > 2`, false},
		{`{} | {.a}`, false},
		{`{} >> {.a}`, false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			q, err := traceql_ir.Parse(tc.query)
			if err != nil {
				t.Fatal(err)
			}
			eval, err := PlanEval(q)
			if err != nil {
				t.Fatal(err)
			}
			_, attrless := eval.(*EvalFinalizerPlanner).Main.(*AttrlessEvaluatorPlanner)
			if attrless != tc.attrless {
				t.Errorf("estimated by %T, want attrless %v", eval.(*EvalFinalizerPlanner).Main, tc.attrless)
			}
		})
	}
}
