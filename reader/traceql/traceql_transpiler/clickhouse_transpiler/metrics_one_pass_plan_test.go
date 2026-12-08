package clickhouse_transpiler

import (
	"testing"
	"time"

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

// A lone selector's duration conditions also apply to each traces row, as far
// as the filter requires them.
func TestRowFilterIsWhatTheFilterRequiresOfARow(t *testing.T) {
	for _, c := range []struct{ query, want string }{
		{`{.a = 1 && duration > 1s}`, `{duration > 1s}`},
		{`{duration > 1s && .a = 1 && duration < 2s} | select(.x)`, `{duration > 1s && duration < 2s}`},
		{`{(.a = 1 && duration > 1s) || (.b = 1 && duration > 2s)}`, `{duration > 1s || duration > 2s}`},
		{`{.a = 1 && (duration > 1s || duration < 1ms)}`, `{duration > 1s || duration < 1ms}`},
		{`{.a = 1 || duration > 1s}`, ``},
		{`{.a = 1 && (.b = 1 || duration > 1s)}`, ``},
		{`{!(.a = 1 && duration > 1s)}`, ``},
		{`{nestedSetParent < 0 || duration > 1s}`, ``},
		{`{.a = 1}`, ``},
		{`{}`, ``},
		{`{.a = 1 && duration > 1s} >> {}`, ``},
		{`{.a = 1 && duration > 1s} | count() > 1`, ``},
	} {
		got := planMetricsQuery(t, c.query+" | rate()").spans.RowFilter
		if c.want == "" {
			if got != nil {
				t.Errorf("%s requires %s of a row, want nothing", c.query, got)
			}
			continue
		}
		want := planMetricsQuery(t, c.want+" | rate()").spans.OnePass.Filter
		if got == nil || got.String() != want.String() {
			t.Errorf("%s requires %v of a row, want %s", c.query, got, want)
		}
	}
}

// Only a lone selector matches rows by start time. A compare() selection
// matches as its baseline does.
func TestLoneSelectorCountsByStart(t *testing.T) {
	for query, want := range map[string]bool{
		`{}`: true, `{.a = 1}`: true, `({.a = 1}) | select(.x)`: true, `{!(.a = 1)}`: true,
		`{.a = 1} | coalesce()`: true, `{.a = 1} && {.b = 1}`: false, `{.a = 1} > {.b = 1}`: false,
		`{.a = 1} | count() > 1`: false, `{.a = 1} | by(.x)`: false, `{.a = 1} | {.b = 1}`: false,
	} {
		q, err := traceql_ir.Parse(query + " | compare({.c = 1})")
		if err != nil {
			t.Fatal(err)
		}
		if got := LoneSelector(q); got != want {
			t.Errorf("LoneSelector(%s) = %v", query, got)
		}
		plan, err := PlanCompare(q, q.Metrics.Compare.Filter, time.Time{}, time.Time{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if s, ok := plan.Metrics.(*StructuralQueryPlanner); ok {
			plan.Metrics = s.Main
		}
		c := plan.Metrics.(*comparePlanner)
		if c.Baseline.ByStart != want || c.Selection.ByStart != want {
			t.Errorf("%s: baseline by start %v, selection %v, want %v", query, c.Baseline.ByStart, c.Selection.ByStart, want)
		}
	}
}
