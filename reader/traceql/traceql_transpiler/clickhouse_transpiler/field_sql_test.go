package clickhouse_transpiler

import (
	"testing"

	"github.com/stretchr/testify/require"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

func selectorFilter(t *testing.T, query string) traceql_ir.FieldExpr {
	t.Helper()
	return mustParseQuery(t, query).Pipeline.Elements[0].(*traceql_ir.Selector).Filter
}

// An operand of the wrong type makes an expression nil, not an error.
func TestWrongTypeOperandsPlan(t *testing.T) {
	for _, query := range []string{
		`{-(!.a)}`,
		`{!.a + .b}`,
		`{.a + !.b = .c}`,
		`{!.a + 1 = 2}`,
		`{!(.a * .b) = false}`,
		`{} | by(-(!.a))`,
		`{} | by(!.a + .b)`,
		`{} | avg(-(!.a)) >= 0`,
		`{} | avg(!.a + 1) >= 0`,
	} {
		t.Run(query, func(t *testing.T) {
			_, err := planSearch(t, query).Process(testPlannerContext(3))
			require.NoError(t, err)
		})
	}
}

// Ordered booleans and arithmetic as a filter hold for no span, so they read
// no attribute.
func TestFiltersThatNeverHoldReadNothing(t *testing.T) {
	for query, reads := range map[string]bool{
		`{!.a > .b}`:   false,
		`{!.a >= .b}`:  false,
		`{.a < !.b}`:   false,
		`{!.a <= !.b}`: false,
		`{-(!.a)}`:     false,
		`{!.a + .b}`:   false,
		`{!.a = .b}`:   true,
		`{!.a != .b}`:  true,
	} {
		t.Run(query, func(t *testing.T) {
			read := false
			c := &fieldSQL{attr: func(key string) string { read = true; return key }, duration: "duration"}
			_, err := c.filter(selectorFilter(t, query))
			require.NoError(t, err)
			require.Equal(t, reads, read)
		})
	}
}

// Only a filter that can hold for spans lacking its keys reads the anchor key.
func TestNotFilterPivotKeys(t *testing.T) {
	for query, want := range map[string][]string{
		`{!.a}`:         {"a"},
		`{!!.a}`:        {"a"},
		`{!.a = false}`: {"a"},
		`{!.a != nil}`:  {"a"},
		`{!.a = nil}`:   {"a", anchorKey},
		`{!(.a = 1)}`:   {"a", anchorKey},
		`{!!(.a = 1)}`:  {"a", anchorKey},
	} {
		t.Run(query, func(t *testing.T) {
			pivot, err := newFieldPivotFor(selectorFilter(t, query))
			require.NoError(t, err)
			require.Equal(t, want, pivot.keys)
		})
	}
}

func searchSQL(t *testing.T, query string) string {
	t.Helper()
	sel, err := planSearch(t, query).Process(testPlannerContext(3))
	require.NoError(t, err)
	text, err := sel.String(sql.DefaultCtx())
	require.NoError(t, err)
	return text
}

// span:status, span:kind and span:statusMessage plan as their unscoped names.
func TestSpanScopedIntrinsics(t *testing.T) {
	for scoped, unscoped := range map[string]string{
		`{span:status = error}`:           `{status = error}`,
		`{span:status != ok}`:             `{status != ok}`,
		`{span:kind = server}`:            `{kind = server}`,
		`{span:statusMessage =~ "x.*"}`:   `{statusMessage =~ "x.*"}`,
		`{span:kind = .a}`:                `{kind = .a}`,
		`{error = span:status}`:           `{error = status}`,
		`{span:status = error && .a = 1}`: `{status = error && .a = 1}`,
	} {
		t.Run(scoped, func(t *testing.T) {
			require.Equal(t, searchSQL(t, unscoped), searchSQL(t, scoped))
		})
	}
}

func TestSelectSpanScopedIntrinsics(t *testing.T) {
	keys, err := spanValueKeys(mustParseQuery(t, `{} | select(span:status, span:kind, span:statusMessage)`))
	require.NoError(t, err)
	require.Equal(t, []string{"status", "kind", "statusMessage"}, keys)
}
