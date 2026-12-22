package promql_transpiler

import (
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/promql/metricread"
	"github.com/metrico/qryn/v5/reader/promql/promql_parser"
)

// TestTranspileIsDeterministic requires two independent Parse+TranspileExpressionV2
// passes over the same query to produce a byte-identical residual expression and
// byte-identical SQL for every substitute.
func TestTranspileIsDeterministic(t *testing.T) {
	queries := []string{
		`sum by (job) (rate(http_requests_total{job="myjob"}[5m]))`,
		`sum(rate(a[5m])) / sum(rate(b[5m]))`,
	}
	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			first := transpileForDeterminism(t, query)
			second := transpileForDeterminism(t, query)
			if first != second {
				t.Fatalf("transpile is not deterministic:\n first: %s\nsecond: %s", first, second)
			}
		})
	}
}

// transpileForDeterminism returns the residual expression followed by each
// substitute's name and SQL, in name order.
func transpileForDeterminism(t *testing.T, query string) string {
	t.Helper()
	from := time.Unix(1700000000, 0)
	expr, err := promql_parser.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	expr, err = TranspileExpressionV2(expr, metricread.Grid{StartMs: from.UnixMilli(), EndMs: from.Add(time.Hour).UnixMilli(), StepMs: 15000}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(expr.Substitutes) == 0 {
		t.Fatalf("%s: no substitutes, so the test would not exercise substitute naming", query)
	}

	names := make([]string, 0, len(expr.Substitutes))
	for name := range expr.Substitutes {
		names = append(names, name)
	}
	sort.Strings(names)

	var out strings.Builder
	out.WriteString(expr.Expr.String())
	for _, name := range names {
		str := metricread.PushdownSQL(expr.Substitutes[name].Pushdown)
		out.WriteString("\n" + name + ": " + str)
	}
	return out.String()
}
