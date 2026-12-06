package clickhouse_transpiler

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/plugins"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	dbversion "github.com/metrico/qryn/v5/reader/utils/dbVersion"
)

// autocompletePlans plans tags v2 and values v2 of key x for query.
func autocompletePlans(t *testing.T, query string) map[string]*SearchPlan {
	t.Helper()
	q, err := traceql_ir.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	tags, err := PlanTagsV2(q)
	if err != nil {
		t.Fatal(err)
	}
	values, err := PlanValuesV2(q, "x")
	if err != nil {
		t.Fatal(err)
	}
	return map[string]*SearchPlan{"tags": tags, "values": values}
}

// filteredQueries are the search queries that select some spans.
func filteredQueries() []string {
	return slices.DeleteFunc(slices.Clone(searchQueries), func(q string) bool { return q == `{}` })
}

func TestAutocompleteWithoutSelectorReadsEverySpan(t *testing.T) {
	for _, query := range []string{``, `{}`, `({})`, `{} | rate()`} {
		var q *traceql_ir.Query
		if query != "" {
			var err error
			if q, err = traceql_ir.Parse(query); err != nil {
				t.Fatal(err)
			}
		}
		if !AllSpans(q) {
			t.Errorf("AllSpans(%q) = false", query)
		}
		tags, err := PlanTagsV2(q)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := tags.Data.(*AllTagsRequestPlanner); !ok || len(tags.Ids) != 0 {
			t.Errorf("tags v2 of %q is %#v, want every key in one statement", query, tags)
		}
		values, err := PlanValuesV2(q, "x")
		if err != nil {
			t.Fatal(err)
		}
		if v, ok := values.Data.(*AllValuesRequestPlanner); !ok || v.Key != "x" || len(values.Ids) != 0 {
			t.Errorf("values v2 of %q is %#v, want every value of x in one statement", query, values)
		}
	}
	for _, query := range filteredQueries() {
		q, err := traceql_ir.Parse(query)
		if err != nil {
			t.Fatal(err)
		}
		if AllSpans(q) {
			t.Errorf("AllSpans(%q) = true", query)
		}
	}
}

func TestAutocompleteSuggestsDistinctSortedKeysAndValues(t *testing.T) {
	plans := autocompletePlans(t, `{.a = 1} >> {.b = 2}`)
	tags := renderPlan(t, plans["tags"].Data, testPlannerContext(3))
	if !regexp.MustCompile(`GROUP BY key ORDER BY key asc +LIMIT 5`).MatchString(tags) {
		t.Errorf("tags are not distinct keys in order:\n%s", tags)
	}
	values := renderPlan(t, plans["values"].Data, testPlannerContext(3))
	if !regexp.MustCompile(`GROUP BY val ORDER BY val asc +LIMIT 5`).MatchString(values) || !strings.Contains(values, "(key) == ('x')") {
		t.Errorf("values are not distinct values of x in order:\n%s", values)
	}
}

func TestAutocompleteTreatsQuotedNamesLikeBareOnes(t *testing.T) {
	for quoted, bare := range map[string]string{
		`{ ."foo" = "a" }`:                  `{ .foo = "a" }`,
		`{ span."foo".bar = 1 }`:            `{ span.foo.bar = 1 }`,
		`{ .a = ."b" }`:                     `{ .a = .b }`,
		`{ ."foo" = 1 } >> { .x"bar" = 2 }`: `{ .foo = 1 } >> { .xbar = 2 }`,
	} {
		bares := autocompletePlans(t, bare)
		for kind, plan := range autocompletePlans(t, quoted) {
			t.Run(kind+" "+quoted, func(t *testing.T) {
				got, want := renderSearch(t, plan, testPlannerContext(7)), renderSearch(t, bares[kind], testPlannerContext(7))
				if got != want {
					t.Errorf("got:\n%s\nwant:\n%s", got, want)
				}
			})
		}
	}
}

// durationOnlyQueries have a filter of duration comparisons alone.
var durationOnlyQueries = []string{
	`{duration > 0ms}`, `{span:duration > 0ms}`, `{duration >= 1s && duration < 2s}`,
	`{duration = 1ms || duration != 2ms}`, `({duration > 0ms})`, `{duration > 1ms} | select(.x)`,
	`{duration > 1ms && duration < 1s || span:duration != 5ms}`,
	`{(duration > 1ms || duration < 1ns) && span:duration != 5ms}`,
}

// A duration-only filter is decided on each attribute row: one statement over
// the attribute index with no ids stage.
func TestAutocompleteDurationOnlyIsOneStatement(t *testing.T) {
	for _, query := range durationOnlyQueries {
		for kind, plan := range autocompletePlans(t, query) {
			t.Run(kind+" "+query, func(t *testing.T) {
				if len(plan.Ids) != 0 {
					t.Fatalf("%d ids statements", len(plan.Ids))
				}
				got := renderPlan(t, plan.Data, testPlannerContext(3))
				for _, want := range []string{"FROM tempo_traces_attrs_gin", "traces_idx.duration", "(date) >=", "(date) <=",
					"traces_idx.timestamp_ns", "LIMIT 5"} {
					if !strings.Contains(got, want) {
						t.Errorf("no %q in %s", want, got)
					}
				}
				if strings.Contains(got, SearchResultTable) {
					t.Errorf("reads the ids table: %s", got)
				}
				if wantKey := kind == "values"; strings.Contains(got, "(key) == ('x')") != wantKey {
					t.Errorf("key filter is not %v: %s", wantKey, got)
				}
			})
		}
	}
}

// A registered InitIndexPlannerPlugin scopes autocomplete through the result spans.
func TestAutocompleteDurationOnlyKeepsResultStageUnderInitIndexPlugin(t *testing.T) {
	called := 0
	plugins.RegisterInitIndexPlannerPlugin(func() shared.SQLRequestPlanner {
		called++
		return &InitIndexPlanner{dist: true}
	})
	t.Cleanup(func() { plugins.RegisterInitIndexPlannerPlugin(nil) })
	for _, query := range durationOnlyQueries {
		for kind, plan := range autocompletePlans(t, query) {
			if !plan.Portioned {
				t.Errorf("%s %s: no result spans stage", kind, query)
			}
		}
	}
	if called == 0 {
		t.Error("plugin not called")
	}
}

func TestAutocompleteDurationFilterTermsApplyToTheRow(t *testing.T) {
	for query, want := range map[string]string{
		`{duration >= 1s && duration < 2s}`:   "(((traces_idx.duration) >= (1000000000)) and ((traces_idx.duration) < (2000000000)))",
		`{duration = 1ms || duration != 2ms}`: "(((traces_idx.duration) == (1000000)) or ((traces_idx.duration) != (2000000)))",
	} {
		got := renderPlan(t, autocompletePlans(t, query)["tags"].Data, testPlannerContext(3))
		if !strings.Contains(got, want) {
			t.Errorf("%s:\nwant %s in\n%s", query, want, got)
		}
	}
}

func TestAutocompleteOtherFiltersKeepTheirResultStage(t *testing.T) {
	for _, query := range []string{
		`{.a = 1}`, `{.a = 1 || duration > 0ms}`, `{.a = 1 && duration > 0ms}`, `{duration > 0ms && true}`,
		`{true}`, `{duration * 2 > 1s}`, `{duration > 1ms} | count() > 2`, `{duration > 1ms} >> {duration > 2ms}`,
		`{duration > 1ms} && {duration > 2ms}`, `{.duration > 1ms}`,
	} {
		for kind, plan := range autocompletePlans(t, query) {
			if !plan.Portioned {
				t.Errorf("%s %s: no result spans stage", kind, query)
			}
		}
	}
}

// attrsResult unwraps plan's data statement to its result spans expression.
func attrsResult(t *testing.T, plan *SearchPlan) (structural bool, attrs *resultAttrsPlanner) {
	t.Helper()
	statement := plan.Data
	if s, ok := statement.(*StructuralQueryPlanner); ok {
		structural = true
		statement = s.Main
	}
	attrs, ok := statement.(*resultAttrsPlanner)
	if !ok {
		t.Fatalf("data statement is %T", statement)
	}
	return structural, attrs
}

// Autocomplete suggests from the spans search returns: the same evaluated expression.
func TestAutocompleteReadsTheSearchResultSpans(t *testing.T) {
	for _, query := range filteredQueries() {
		_, searchExpr := searchStages(t, planSearch(t, query))
		want := describePlan(t, searchExpr)
		for kind, plan := range autocompletePlans(t, query) {
			t.Run(kind+" "+query, func(t *testing.T) {
				if len(plan.Ids) != 0 || !plan.Portioned {
					t.Errorf("want one portioned statement, got %d ids statements", len(plan.Ids))
				}
				structural, attrs := attrsResult(t, plan)
				if got := describePlan(t, attrs.Result); got != want {
					t.Errorf("autocomplete plan %s, search plan %s", got, want)
				}
				if structural != slices.Contains(structuralQueries, query) {
					t.Errorf("structural gate = %v", structural)
				}
			})
		}
	}
}

func TestAutocompleteJoinsResultSpansOnTraceAndSpan(t *testing.T) {
	join := regexp.MustCompile(`\(traces_idx\.trace_id, traces_idx\.span_id\) IN \(_\d+result_span_ids\)`)
	for _, query := range filteredQueries() {
		for kind, plan := range autocompletePlans(t, query) {
			t.Run(kind+" "+query, func(t *testing.T) {
				res := renderPlan(t, plan.Data, testPlannerContext(3))
				if !join.MatchString(res) || strings.Count(res, " IN (_") != strings.Count(res, "result_span_ids)") {
					t.Errorf("attributes are not read by (trace_id, span_id) alone:\n%s", res)
				}
				if strings.Contains(res, SearchResultTable) || strings.Contains(res, "GLOBAL") {
					t.Errorf("reads a shipped id set:\n%s", res)
				}
			})
		}
	}
}

func TestAutocompleteSpansAreUncapped(t *testing.T) {
	for _, query := range filteredQueries() {
		for kind, plan := range autocompletePlans(t, query) {
			t.Run(kind+" "+query, func(t *testing.T) {
				data := renderPlan(t, plan.Data, testPlannerContext(3))
				if n := strings.Count(data, "LIMIT"); n != 1 || !strings.HasSuffix(strings.TrimSuffix(data, " SETTINGS enable_analyzer=1"), " LIMIT 5") {
					t.Errorf("want only the suggestion limit, got %d limits:\n%s", n, data)
				}
			})
		}
	}
}

func TestAutocompleteSpanStartIsLeftOpenRightClosed(t *testing.T) {
	for _, query := range filteredQueries() {
		for kind, plan := range autocompletePlans(t, query) {
			t.Run(kind+" "+query, func(t *testing.T) {
				res := renderPlan(t, plan.Data, testPlannerContext(3))
				bounds := spanStartBounds(res)
				if len(bounds) == 0 {
					t.Fatalf("no span start bounds:\n%s", res)
				}
				for _, b := range bounds {
					if b != ">86390" && b != "<=86410" {
						t.Errorf("span start bound %s, want >86390 or <=86410:\n%s", b, res)
					}
				}
			})
		}
	}
}

// The root filter applies on every evaluation of a plan.
func TestAutocompleteRootFilterAppliesToTheResultSpans(t *testing.T) {
	for kind, plan := range autocompletePlans(t, `{nestedSetParent < 0 && .a = 1}`) {
		for i := 0; i < 2; i++ {
			if res := renderPlan(t, plan.Data, testPlannerContext(3)); !strings.Contains(res, rootColumn) {
				t.Errorf("%s, evaluation %d: root filter missing from the result spans:\n%s", kind, i+1, res)
			}
		}
	}
}

func TestAutocompleteStructuralQueriesNeedClickHouse249AndTheAnalyzer(t *testing.T) {
	old := testPlannerContext(3)
	old.VersionInfo = map[string]int64{}
	for _, query := range filteredQueries() {
		structural := slices.Contains(structuralQueries, query)
		for kind, plan := range autocompletePlans(t, query) {
			_, err := plan.Data.Process(old)
			if structural && err != errStructuralVersion {
				t.Errorf("%s %s: error = %v, want %v", kind, query, err, errStructuralVersion)
			}
			if !structural && err != nil {
				t.Errorf("%s %s: %v", kind, query, err)
			}
			res := renderPlan(t, plan.Data, testPlannerContext(3))
			if strings.HasSuffix(res, " SETTINGS enable_analyzer=1") != structural ||
				strings.Count(res, "enable_analyzer") != map[bool]int{true: 1}[structural] {
				t.Errorf("%s %s: enable_analyzer pinned wrongly:\n%s", kind, query, res)
			}
		}
	}
}

// On a cluster each shard matches and reads its own spans over local tables,
// and the coordinator merges the distinct suggestions.
func TestAutocompleteRunsWholeOnEachShard(t *testing.T) {
	view := regexp.MustCompile(`^\s*SELECT (key|val) FROM cluster\('[^']+', view\((.*)\)\) GROUP BY (key|val) ORDER BY (key|val) asc +LIMIT 5 SETTINGS (enable_analyzer=1, )?prefer_localhost_replica=0$`)
	for _, query := range filteredQueries() {
		for kind, plan := range autocompletePlans(t, query) {
			t.Run(kind+" "+query, func(t *testing.T) {
				ctx := testPlannerContext(3)
				ctx.IsCluster = true
				res := renderPlan(t, plan.Data, ctx)
				m := view.FindStringSubmatch(res)
				if m == nil {
					t.Fatalf("not run on each shard:\n%s", res)
				}
				for _, bad := range []string{"GLOBAL", "_dist", "cluster(", SearchResultTable} {
					if strings.Contains(m[2], bad) {
						t.Errorf("shard statement holds %q:\n%s", bad, m[2])
					}
				}
			})
		}
	}
}

// A user that can't change a setting of the per-shard statement reads the
// Distributed attrs, each shard matching its own spans, without settings.
func TestAutocompleteWithoutSettingsMatchesSpansShardLocally(t *testing.T) {
	dist := regexp.MustCompile(`\w+_dist\b`)
	outer := regexp.MustCompile(`FROM tempo_traces_attrs_gin_dist as traces_idx WHERE .*\(traces_idx\.trace_id, traces_idx\.span_id\) IN \(\w*result_span_ids\)`)
	for _, c := range []struct {
		refused        string
		skip, perShard bool
	}{
		{"prefer_localhost_replica", false, false},
		{"prefer_localhost_replica", true, false},
		{"skip_unavailable_shards", true, false},
		{"skip_unavailable_shards", false, true},
	} {
		for _, query := range filteredQueries() {
			perShard := c.perShard || slices.Contains(structuralQueries, query)
			for kind, plan := range autocompletePlans(t, query) {
				t.Run(fmt.Sprintf("%s skip=%t %s %s", c.refused, c.skip, kind, query), func(t *testing.T) {
					ctx := testPlannerContext(3)
					ctx.IsCluster, ctx.SkipUnavailableShards = true, c.skip
					ctx.VersionInfo = maps.Clone(ctx.VersionInfo)
					ctx.VersionInfo[dbversion.RefusedSetting(c.refused)] = 0
					res := renderPlan(t, plan.Data, ctx)
					if perShard {
						if !strings.Contains(res, "FROM cluster(") || !strings.Contains(res, "prefer_localhost_replica=0") {
							t.Errorf("not run on each shard:\n%s", res)
						}
						return
					}
					if n := len(dist.FindAllString(res, -1)); n != 1 || !outer.MatchString(res) {
						t.Errorf("want one distributed read, the outer attrs read, filtered by a plain IN (%d found):\n%s", n, res)
					}
					for _, bad := range []string{"GLOBAL", "cluster(", "SETTINGS"} {
						if strings.Contains(res, bad) {
							t.Errorf("statement holds %q:\n%s", bad, res)
						}
					}
				})
			}
		}
	}
}
