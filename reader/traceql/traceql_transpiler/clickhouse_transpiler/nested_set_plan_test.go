package clickhouse_transpiler

import (
	"regexp"
	"strings"
	"testing"
)

// tracesReads matches each read of the traces table.
var tracesReads = regexp.MustCompile(`tempo_traces(_dist)? as `)

// Search without select() or filtered fields reads no values.
func TestSearchWithoutKeysReadsNoValues(t *testing.T) {
	for _, query := range []string{`{}`, `count() > 1`, `by(.b * 2) | by(duration)`, `{duration > 1s} | avg(.b) > 1`, `{rootName = "r"} !~ {}`} {
		ids, data := renderSearch(t, query, testPlannerContext(3))
		res := ids + "\n" + data
		if strings.Contains(res, "selected_attrs") || strings.Contains(res, "selected_nested_set") {
			t.Errorf("%s reads selected values:\n%s", query, res)
		}
	}
}

// Search echoes the fields every spanset filter reads as if selected: the
// union across the query, next to the select() fields.
func TestSearchEchoesFilteredFields(t *testing.T) {
	for query, want := range map[string]string{
		`{.a = 1}`: `a`,
		`{.a = 1 && name = "n"} >> {span.b = 2 || status = error} | select(.x)`: `x,a,name,b,status`,
		`{.a = 1} | count() > 1 | {kind = server && .a != nil}`:                 `a,kind`,
		`{nestedSetParent < 0} &>> {nestedSetRight - nestedSetLeft = 1}`:        `nestedSetParent,nestedSetRight,nestedSetLeft`,
		`{duration > 1s && rootServiceName = "s" && traceDuration > 1s}`:        ``,
		`{.nestedSetLeft = "x"}`: `nestedSetLeft`,
	} {
		keys, err := spanValueKeys(mustParseQuery(t, query))
		if err != nil || strings.Join(keys, ",") != want {
			t.Errorf("spanValueKeys(%s) = %v, %v; want %s", query, keys, err, want)
		}
	}
}

// A root filter echoes nestedSetParent from the side table.
func TestSearchEchoesRootFilter(t *testing.T) {
	_, res := renderSearch(t, `{nestedSetParent < 0 && .a = 1}`, testPlannerContext(3))
	for _, want := range []string{
		`(key IN ('a'))`,
		`arraySort(arrayConcat(selected_attrs.kv, [('nestedSetParent', toString(ifNull(selected_nested_set.parent_, 0)))]))`,
	} {
		if !strings.Contains(res, want) {
			t.Errorf("%q missing:\n%s", want, res)
		}
	}
}

func TestSearchSpanCapKeepsEarliestStarts(t *testing.T) {
	const earliestCap = "arraySlice(arraySort(groupUniqArray((result_spans.timestamp_ns, result_spans.span_id))), 1, 3)"
	for _, query := range searchQueries {
		res := renderPlan(t, planSearch(t, query), testPlannerContext(3))
		if !strings.Contains(res, earliestCap) {
			t.Errorf("%s: span cap is not earliest start, ties by span id:\n%s", query, res)
		}
	}
}

func TestSearchRootFilterBeforeSpanCap(t *testing.T) {
	const query = `{nestedSetParent < 0 && .a = 1}`
	_, expr := searchStages(t, planSearch(t, query))
	res := renderPlan(t, &SearchSpansetPlanner{Main: expr}, testPlannerContext(3))
	if !strings.Contains(res, rootColumn) {
		t.Errorf("root filter missing from the spanset stage:\n%s", res)
	}
	ids, data := renderSearch(t, query, testPlannerContext(3))
	if n := strings.Count(ids+data, "traces.parent_id"); n != 1 {
		t.Errorf("root filter applied %d times, want once:\n%s\n%s", n, ids, data)
	}
}

func TestAutocompleteRootFilterAppliesToTheResultSpans(t *testing.T) {
	for kind, plan := range autocompletePlans(t, `{nestedSetParent < 0 && .a = 1}`) {
		for i := 0; i < 2; i++ {
			res := renderPlan(t, plan.Ids.Statement, testPlannerContext(3))
			if !strings.Contains(res, rootColumn) {
				t.Errorf("%s, evaluation %d: root filter missing from the result spans:\n%s", kind, i+1, res)
			}
		}
	}
}

func TestMetricsRootFilterAppliesToTheirSpans(t *testing.T) {
	res := renderPlan(t, planMetrics(t, `{nestedSetParent < 0 && .a = 1}`).Metrics, testPlannerContext(3))
	if !strings.Contains(res, "metrics_traces.parent_id = '')") {
		t.Errorf("root filter missing from the metrics spans:\n%s", res)
	}
}

// A root filter beside an attribute reads the root flag of each row from the
// one read, and keeps the attribute's values and the flag in one filter.
func TestOnePassMetricsFoldARootFilterOntoTheRead(t *testing.T) {
	plan := planMetricsQuery(t, `{nestedSetParent < 0 && .a = "1"} | rate()`)
	if plan.ReadsRows() {
		t.Error("reads the rows alone")
	}
	for _, cluster := range []bool{false, true} {
		ctx := testPlannerContext(3)
		ctx.IsCluster = cluster
		res := renderPlan(t, plan.Metrics, ctx)
		in := "(traces.trace_id, traces.span_id) IN"
		if cluster {
			in = "(traces.trace_id, traces.span_id) GLOBAL IN"
		}
		for _, want := range []string{"traces.parent_id as parent_id", in, "inner JOIN", "metrics_traces.parent_id = '')"} {
			if !strings.Contains(res, want) {
				t.Errorf("no %q in:\n%s", want, res)
			}
		}
		if got := len(tracesReads.FindAllString(res, -1)); got != 1 {
			t.Errorf("%d traces reads, want 1:\n%s", got, res)
		}
		if strings.Contains(res, "result_span_ids") {
			t.Errorf("reads an ids statement:\n%s", res)
		}
	}
}

// Metrics over result spans read the stored nested-set values of those spans,
// keyed by the result's trace ids, from the distributed table on a cluster.
func TestMetricsReadNestedSetValuesOfTheResultSpans(t *testing.T) {
	plan := planMetricsQuery(t, `{.a = 1} | avg_over_time(nestedSetRight) by (nestedSetLeft, nestedSetRight)`)
	for _, cluster := range []bool{false, true} {
		ctx := testPlannerContext(3)
		ctx.IsCluster = cluster
		res := regexp.MustCompile(`\b_\d+`).ReplaceAllString(renderPlan(t, plan.Metrics, ctx), "_N")
		table, in := "tempo_traces_nested_set as ns", "(ns.trace_id IN ( SELECT trace_id FROM _Nresult_span_ids))"
		if cluster {
			table, in = "tempo_traces_nested_set_dist as ns", "(ns.trace_id GLOBAL IN ( SELECT trace_id FROM _Nresult_span_ids))"
		}
		for _, want := range []string{
			table, in,
			"argMax(ns.right, ns.version) as right_, argMax(ns.left, ns.version) as left_",
			"ifNull(_Nmetrics_nested_set.right_, 0) as nested_set_right, ifNull(_Nmetrics_nested_set.left_, 0) as nested_set_left",
		} {
			if !strings.Contains(res, want) {
				t.Errorf("cluster %v: %q missing:\n%s", cluster, want, res)
			}
		}
	}
}

// A lone selector over no attribute key reads the traces table once and joins
// the nested-set values it reads, keyed by the read's own trace ids.
func TestOnePassMetricsJoinNestedSetOverTheirOwnIds(t *testing.T) {
	for _, query := range []string{`{nestedSetLeft > 2} | rate()`, `{nestedSetParent < 0} | avg_over_time(nestedSetRight)`,
		`{} | rate() by (nestedSetLeft)`} {
		for _, cluster := range []bool{false, true} {
			t.Run(query, func(t *testing.T) {
				ctx := testPlannerContext(3)
				ctx.IsCluster = cluster
				res := renderPlan(t, planMetricsQuery(t, query).Metrics, ctx)
				if !regexp.MustCompile(`ns\.trace_id (GLOBAL )?IN \( SELECT trace_id FROM \w*metrics_traces\)`).MatchString(res) {
					t.Errorf("nested-set values aren't keyed by the read's ids:\n%s", res)
				}
				if got := len(tracesReads.FindAllString(res, -1)); got != 1 {
					t.Errorf("%d traces reads, want 1:\n%s", got, res)
				}
				if strings.Contains(res, "result_span_ids") {
					t.Errorf("reads an ids statement:\n%s", res)
				}
			})
		}
	}
}

// A lone root filter is a condition on each traces row, read in one pass.
func TestOnePassMetricsReadTheRootFlagOfTheRow(t *testing.T) {
	plan := planMetricsQuery(t, `{nestedSetParent < 0} | rate()`)
	if !plan.ReadsRows() {
		t.Error("{nestedSetParent < 0} doesn't read the rows")
	}
	res := renderPlan(t, plan.Metrics, testPlannerContext(3))
	if !strings.Contains(res, "(traces.parent_id = '')") {
		t.Errorf("no root condition on the row:\n%s", res)
	}
	if got := len(tracesReads.FindAllString(res, -1)); got != 1 || strings.Contains(res, "result_span_ids") {
		t.Errorf("%d traces reads, or an ids statement:\n%s", got, res)
	}
}

// A metric that reads a nested-set field joins it off the one-pass read, so
// it doesn't read the traces rows alone.
func TestNestedSetFieldsDontReadRowsAlone(t *testing.T) {
	for _, query := range []string{`{} | rate() by (nestedSetLeft)`, `{} | avg_over_time(nestedSetRight)`, `{nestedSetLeft > 2} | rate()`} {
		if planMetricsQuery(t, query).ReadsRows() {
			t.Errorf("%s reads the rows alone", query)
		}
	}
	if !planMetricsQuery(t, `{} | rate()`).ReadsRows() {
		t.Error("{} | rate() doesn't read the rows")
	}
}
