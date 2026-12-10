package clickhouse_transpiler

import (
	"strings"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// Every search shape returns the rank the reader merges portions by.
func TestFinalSelectHasTheRank(t *testing.T) {
	shapes := []string{
		`{}`, `{} | select(.x)`, `{.a = 1}`, `{.a}`, `{.a} >> {.b}`, `{.a} && {.b}`, `{.a} !>> {.b}`,
		`{.a} | count() > 2`, `{.a} | by(.x)`, `{.a} || {.b}`, `{.a} | select(.x)`,
	}
	for _, query := range shapes {
		t.Run(query, func(t *testing.T) {
			req, err := planSearch(t, query).Process(testPlannerContext(3))
			if err != nil {
				t.Fatal(err)
			}
			cols := req.GetSelect()
			last, err := cols[len(cols)-1].String(sql.DefaultCtx())
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasSuffix(last, "as trace_newest") {
				t.Errorf("last column %q, want trace_newest", last)
			}
		})
	}
}

func estimateOf(t *testing.T, query string) shared.SQLRequestPlanner {
	t.Helper()
	q, err := traceql_ir.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	eval, err := PlanEval(q)
	if err != nil {
		t.Fatal(err)
	}
	return eval.(*EvalFinalizerPlanner).Main
}

func TestStructuralQueriesEstimateEverySpanInRange(t *testing.T) {
	queries := []string{`{.a} && ({.b} >> {.c})`, `({.a} >> {.b}) | count() > 1`, `{} ~ {.a}`, `{} >> {.a}`}
	for _, op := range []string{">", "<", "~", "!>", "!<", "!~", "&>", "&<", "&~", ">>", "<<", "!>>", "!<<", "&>>", "&<<"} {
		queries = append(queries, `{.a = 1} `+op+` {.b = 1}`)
	}
	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			estimate := estimateOf(t, query)
			if _, ok := estimate.(*AllSpansEvaluatorPlanner); !ok {
				t.Errorf("estimated by %T", estimate)
			}
		})
	}
}

func TestSpanOnlyQueriesKeepTheirEstimates(t *testing.T) {
	for _, query := range []string{`{.a = 1} && {.b = 2}`, `{.a = 1} || {.b = 2}`} {
		t.Run(query, func(t *testing.T) {
			estimate, ok := estimateOf(t, query).(*ComplexEvalOrPlanner)
			if !ok {
				t.Fatalf("estimated by %T", estimateOf(t, query))
			}
			for _, operand := range estimate.Operands {
				if _, all := operand.(*AllSpansEvaluatorPlanner); all {
					t.Errorf("operand estimates every span")
				}
			}
		})
	}
	for _, query := range []string{`{.a = 1}`, `{.a} | count() > 2`} {
		t.Run(query, func(t *testing.T) {
			if _, all := estimateOf(t, query).(*AllSpansEvaluatorPlanner); all {
				t.Errorf("estimates every span")
			}
		})
	}
}
