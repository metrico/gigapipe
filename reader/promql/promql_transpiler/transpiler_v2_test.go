package promql_transpiler

import (
	"fmt"
	"testing"

	"github.com/prometheus/common/model"

	"github.com/metrico/qryn/v5/reader/promql/metricread"
	"github.com/metrico/qryn/v5/reader/promql/promql_parser"
	"github.com/prometheus/prometheus/model/labels"
)

var grid = metricread.Grid{StartMs: 1767225600000, EndMs: 1767226200000, StepMs: 60000}

func transpile(t *testing.T, query string) *promql_parser.Expr {
	t.Helper()
	return transpileAt(t, query, grid, false)
}

func selector(name string, more ...*labels.Matcher) []*labels.Matcher {
	return append(more, labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, name))
}

func TestTranspilePushesDownRangeFunctionsInstantSelectorsAndTheirAggregation(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  string
		subs  []metricread.Pushdown
	}{
		{`rate(x{job="a"}[5m])`, "__metric_subst__1", []metricread.Pushdown{{Grid: grid, Func: "rate", RangeMs: 300000,
			Matchers: selector("x", labels.MustNewMatcher(labels.MatchEqual, "job", "a"))}}},
		{"x", "__metric_subst__1", []metricread.Pushdown{{Grid: grid, RangeMs: 300000, Matchers: selector("x")}}},
		{"sum by (job) (increase(x[10m]))", "__metric_subst__1", []metricread.Pushdown{{Grid: grid, Func: "increase",
			RangeMs: 600000, Matchers: selector("x"),
			Aggregation: &metricread.Aggregation{Op: "sum", Grouping: []string{"job"}}}}},
		{"max without (instance) ((x))", "__metric_subst__1", []metricread.Pushdown{{Grid: grid, RangeMs: 300000,
			Matchers:    selector("x"),
			Aggregation: &metricread.Aggregation{Op: "max", Grouping: []string{"instance"}, Without: true}}}},
		{"sum(rate(x[5m])) / count(last_over_time(y[1m]))", "__metric_subst__1 / __metric_subst__2",
			[]metricread.Pushdown{
				{Grid: grid, Func: "rate", RangeMs: 300000, Matchers: selector("x"),
					Aggregation: &metricread.Aggregation{Op: "sum"}},
				{Grid: grid, Func: "last_over_time", RangeMs: 60000, Matchers: selector("y"),
					Aggregation: &metricread.Aggregation{Op: "count"}},
			}},
		{"topk(3, rate(x[5m]))", "topk(3, __metric_subst__1)", []metricread.Pushdown{{Grid: grid, Func: "rate",
			RangeMs: 300000, Matchers: selector("x")}}},
		{"histogram_quantile(0.9, sum by (le) (rate(x[5m])))", "histogram_quantile(0.9, __metric_subst__1)",
			[]metricread.Pushdown{{Grid: grid, Func: "rate", RangeMs: 300000, Matchers: selector("x"),
				Aggregation: &metricread.Aggregation{Op: "sum", Grouping: []string{"le"}}}}},
		{`sum(rate({__name__=~"a|b"}[5m]))`, "sum(__metric_subst__1)", []metricread.Pushdown{{Grid: grid,
			Func: "rate", RangeMs: 300000, Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, "a|b")}}}},
		{`sum by (job) (increase({job="x"}[5m]))`, "sum by (job) (__metric_subst__1)", []metricread.Pushdown{{Grid: grid,
			Func: "increase", RangeMs: 300000, Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "job", "x")}}}},
		{`max(last_over_time({__name__=~"a|b"}[5m]))`, "__metric_subst__1", []metricread.Pushdown{{Grid: grid,
			Func: "last_over_time", RangeMs: 300000, Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, "a|b")},
			Aggregation: &metricread.Aggregation{Op: "max"}}}},
		{`count({__name__=~"a|b"})`, "__metric_subst__1", []metricread.Pushdown{{Grid: grid, RangeMs: 300000,
			Matchers:    []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, "a|b")},
			Aggregation: &metricread.Aggregation{Op: "count"}}}},
		{"sum(sum by (job) (x))", "sum(__metric_subst__1)", []metricread.Pushdown{{Grid: grid, RangeMs: 300000,
			Matchers: selector("x"), Aggregation: &metricread.Aggregation{Op: "sum", Grouping: []string{"job"}}}}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			expr := transpile(t, tc.query)
			if got := expr.Expr.String(); got != tc.want {
				t.Errorf("expression = %s, want %s", got, tc.want)
			}
			if len(expr.Substitutes) != len(tc.subs) {
				t.Fatalf("%d substitutes, want %d", len(expr.Substitutes), len(tc.subs))
			}
			for i, want := range tc.subs {
				name := "__metric_subst__" + string(rune('1'+i))
				sub, ok := expr.Substitutes[name]
				if !ok || sub.MetricName != name {
					t.Fatalf("no substitute %s in %v", name, expr.Substitutes)
				}
				if got, want := describe(sub.Pushdown), describe(want); got != want {
					t.Errorf("%s = %s, want %s", name, got, want)
				}
			}
		})
	}
}

// describe renders a pushdown with its matchers as PromQL text.
func describe(p metricread.Pushdown) string {
	agg := "none"
	if p.Aggregation != nil {
		agg = fmt.Sprintf("%+v", *p.Aggregation)
	}
	return fmt.Sprintf("%+v %q %d %v %s", p.Grid, p.Func, p.RangeMs, p.Matchers, agg)
}

func TestTranspileLeavesTheEngineWhatItCannotPushDown(t *testing.T) {
	for _, query := range []string{
		"rate(x[5m] offset 1m)",
		"x offset 1m",
		"x @ 100",
		"rate(x[5m] @ end())",
		"deriv(x[5m])",
		"quantile_over_time(0.5, x[5m])",
		"max_over_time(rate(x[5m])[30m:1m])",
		"rate(x[5m:1m])",
		"timestamp(x)",
		"absent(x)",
		"sum(rate(x[5m] offset 1m))",
	} {
		t.Run(query, func(t *testing.T) {
			expr := transpile(t, query)
			if len(expr.Substitutes) != 0 {
				t.Errorf("%s pushed down as %s", query, expr.Expr)
			}
		})
	}
}

func transpileAt(t *testing.T, query string, g metricread.Grid, cluster bool) *promql_parser.Expr {
	t.Helper()
	expr, err := promql_parser.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	if expr, err = TranspileExpressionV2(expr, g, cluster); err != nil {
		t.Fatal(err)
	}
	return expr
}

func TestTranspileGatesRangeFunctionsOnFanOut(t *testing.T) {
	hour := metricread.Grid{StartMs: 0, EndMs: 21600000, StepMs: 10000}
	for _, tc := range []struct {
		query  string
		grid   metricread.Grid
		pushed bool
	}{
		{"rate(x[300s])", hour, true},
		{"rate(x[310s])", hour, false},
		{"sum(rate(x[310s]))", hour, false},
		{"rate(x[1h])", metricread.Grid{StartMs: 0, EndMs: 21600000, StepMs: 60000}, true},
		{"rate(x[1h])", metricread.Grid{StartMs: 0, EndMs: 21600000, StepMs: 15000}, false},
		{"sum(x)", metricread.Grid{StartMs: 0, EndMs: 21600000, StepMs: 1000}, true},
		{"rate(x[1h])", metricread.Grid{StartMs: 3600000, EndMs: 3600000}, true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			expr := transpileAt(t, tc.query, tc.grid, false)
			if pushed := len(expr.Substitutes) > 0; pushed != tc.pushed {
				t.Errorf("step %d: pushed = %v, want %v", tc.grid.StepMs, pushed, tc.pushed)
			}
		})
	}
}

func TestTranspilePushesNothingDownOnACluster(t *testing.T) {
	for _, query := range []string{"x", "sum(x)", "rate(x[5m])", "sum by (job) (rate(x[5m]))"} {
		if expr := transpileAt(t, query, grid, true); len(expr.Substitutes) != 0 {
			t.Errorf("%s pushed down as %s on a cluster", query, expr.Expr)
		}
	}
}

func TestTranspileRecordsTheEarliestRead(t *testing.T) {
	const minute = int64(60000)
	for query, want := range map[string]int64{
		"rate(x[5m]) / sum(increase(y[10m]))": grid.StartMs - 15*minute,
		"x":                                   grid.StartMs - 5*minute,
		"rate(x[5m] offset 1m)":               grid.StartMs - 11*minute,
		"absent(x) or rate(y[1m])":            grid.StartMs - 6*minute,
		"vector(1)":                           grid.StartMs - 5*minute,
	} {
		if got := transpile(t, query).EarliestMs; got != want {
			t.Errorf("%s: earliest read = %d, want %d", query, got, want)
		}
	}
}
