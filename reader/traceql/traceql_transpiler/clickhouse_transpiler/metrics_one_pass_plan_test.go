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

// A lone selector whose filter reads no attribute key finds its spans in the
// traces rows.
func TestAttrlessSelectorReadsRows(t *testing.T) {
	for _, query := range []string{`{}`, `({})`, `{} | select(.x)`, `{true}`,
		`{duration > 1s}`, `({span:duration > 1s})`, `{duration > 1s && duration < 2s}`,
		`{!(duration > 1s)}`, `{duration > 1s} | select(.x)`} {
		if !planMetricsQuery(t, query+" | rate()").ReadsRows() {
			t.Errorf("%s doesn't read the rows", query)
		}
	}
	for _, query := range []string{`{.a = 1}`, `{duration > 1s && .a = 1}`, `{name = "a"}`,
		`{nestedSetParent < 0}`, `{.a = 1} >> {.b = 2}`, `{duration > 1s} && {duration < 2s}`,
		`{duration > 1s} | count() > 1`, `{duration > 1s} | by(.x)`} {
		if planMetricsQuery(t, query+" | rate()").ReadsRows() {
			t.Errorf("%s reads the rows", query)
		}
	}
}
