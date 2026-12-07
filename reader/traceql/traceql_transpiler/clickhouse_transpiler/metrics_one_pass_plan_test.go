package clickhouse_transpiler

import (
	"testing"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
)

// planMetricsQuery plans query, which holds its metrics function.
func planMetricsQuery(t *testing.T, query string) *MetricsPlan {
	t.Helper()
	q, err := traceql_ir.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := PlanMetrics(q, countSpans)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

// A lone `{}` reads every span: the plan says so, and its own statements read
// the rows as stored.
func TestLoneSelectorReadsEverySpan(t *testing.T) {
	for _, query := range []string{`{}`, `({})`, `{} | select(.x)`} {
		if !planMetricsQuery(t, query+" | rate()").EverySpan() {
			t.Errorf("%s doesn't read every span", query)
		}
	}
	for _, query := range []string{`{.a = 1}`, `{duration > 1s}`, `{.a = 1} >> {.b = 2}`} {
		if planMetricsQuery(t, query+" | rate()").EverySpan() {
			t.Errorf("%s reads every span", query)
		}
	}
}
