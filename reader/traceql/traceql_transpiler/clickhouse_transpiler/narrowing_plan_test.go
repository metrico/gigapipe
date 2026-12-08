package clickhouse_transpiler

import (
	"testing"
)

// `{A} | {B}` is the B spans among A's result spans, not a trace-level `&&`.
func TestSpansetStageIsASpanLevelIntersection(t *testing.T) {
	_, expr := searchStages(t, planSearch(t, `{.a = 1} | {.b = 2}`))
	if got := describePlan(t, expr); got != `{.a}|{.b}` {
		t.Errorf("plan = %s", got)
	}
}
