package clickhouse_transpiler

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
)

// autocompletePlans plans tags v2 and values v2 of key x for query.
func autocompletePlans(t *testing.T, query string) map[string]*AutocompletePlan {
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
	return map[string]*AutocompletePlan{"tags": tags, "values": values}
}

// unwrapAutocompletePlan unwraps an autocomplete plan down to its evaluated
// expression: the ids statement's when it has one, else the data statement's.
func unwrapAutocompletePlan(t *testing.T, plan *AutocompletePlan) (structural bool, expr shared.SQLRequestPlanner) {
	t.Helper()
	if plan.Ids == nil {
		switch d := plan.Data.(type) {
		case *SelectTagsPlanner:
			return false, d.Result
		case *SelectValuesPlanner:
			return false, d.Result
		}
		t.Fatalf("autocomplete data statement is %T", plan.Data)
	}
	if plan.Ids.Table != AutocompleteResultTable {
		t.Fatalf("autocomplete ids statement is %#v", plan.Ids)
	}
	ids := plan.Ids.Statement
	if s, ok := ids.(*StructuralQueryPlanner); ok {
		structural = true
		ids = s.Main
	}
	p, ok := ids.(*spanIdsPlanner)
	if !ok {
		t.Fatalf("autocomplete ids statement is %T", ids)
	}
	return structural, p.Result
}

// evaluating is the statement of plan that evaluates the query: the ids
// statement, or the one statement of a query without a structural operator.
func evaluating(plan *AutocompletePlan) shared.SQLRequestPlanner {
	if plan.Ids != nil {
		return plan.Ids.Statement
	}
	return plan.Data
}

// filteredQueries are the search queries that select some spans.
func filteredQueries() []string {
	return slices.DeleteFunc(slices.Clone(searchQueries), func(q string) bool { return q == `{}` })
}

// Autocomplete suggests from the spans search returns: the same evaluated expression.
func TestAutocompleteReadsTheSearchResultSpans(t *testing.T) {
	for _, query := range filteredQueries() {
		_, searchExpr := searchStages(t, planSearch(t, query))
		want := describePlan(t, searchExpr)
		for kind, plan := range autocompletePlans(t, query) {
			t.Run(kind+" "+query, func(t *testing.T) {
				structural, expr := unwrapAutocompletePlan(t, plan)
				if got := describePlan(t, expr); got != want {
					t.Errorf("autocomplete plan %s, search plan %s", got, want)
				}
				if structural != slices.Contains(structuralQueries, query) {
					t.Errorf("structural gate = %v", structural)
				}
				// Only a structural query reads its ids first.
				if (plan.Ids != nil) != structural {
					t.Errorf("ids statement %v for a structural query %v", plan.Ids != nil, structural)
				}
			})
		}
	}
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
		if _, ok := tags.Data.(*AllTagsRequestPlanner); !ok || tags.Ids != nil {
			t.Errorf("tags v2 of %q is %#v, want every key", query, tags)
		}
		values, err := PlanValuesV2(q, "x")
		if err != nil {
			t.Fatal(err)
		}
		if v, ok := values.Data.(*AllValuesRequestPlanner); !ok || v.Key != "x" || values.Ids != nil {
			t.Errorf("values v2 of %q is %#v, want every value of x", query, values)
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
				render := func(p *AutocompletePlan) string {
					data := renderPlan(t, p.Data, testPlannerContext(7))
					if p.Ids == nil {
						return data
					}
					return renderPlan(t, p.Ids.Statement, testPlannerContext(7)) + "\n" + data
				}
				got, want := render(plan), render(bares[kind])
				if got != want {
					t.Errorf("got:\n%s\nwant:\n%s", got, want)
				}
			})
		}
	}
}

// The data statement reads the ids table, sent to the shards with GLOBAL on a
// cluster, and keeps the limit and the byte cap.
func TestAutocompleteDataReadsTheIdsTable(t *testing.T) {
	for _, cluster := range []bool{false, true} {
		for kind, plan := range autocompletePlans(t, `{.a = 1} >> {.b = 2}`) {
			ctx := testPlannerContext(3)
			ctx.IsCluster = cluster
			ctx.AutocompleteMaxBytes = 100
			res := renderPlan(t, plan.Data, ctx)
			for _, want := range []string{"FROM " + AutocompleteResultTable, "left semi JOIN", "LIMIT 5", "bytes_before"} {
				if !strings.Contains(res, want) {
					t.Errorf("%s, cluster %v: no %q:\n%s", kind, cluster, want, res)
				}
			}
			if strings.Contains(res, "GLOBAL IN") != cluster || strings.Contains(res, "global left semi") != cluster {
				t.Errorf("%s, cluster %v: GLOBAL only on a cluster:\n%s", kind, cluster, res)
			}
		}
	}
}

// tableRead matches a read of a traces, attributes or nested-set table.
var tableRead = regexp.MustCompile(`FROM tempo_traces\w*`)

// In a trace_id range portion, every table read of the statement that evaluates
// the query keeps the range: the ids statement, or the one statement of a query
// without a structural operator. Hash portions add none.
func TestAutocompleteRangePortionOnEveryRead(t *testing.T) {
	portion := traceIDPortionSQL(3, 1)
	for _, query := range []string{
		`{.a = 1}`, `{.a} >> {.b}`, `{.a} && {.b}`, `{.a} !>> {.b}`, `{.a} | count() > 2`,
		`{.a} | by(.x)`, `{.a} | avg(.x) > 1`, `{nestedSetParent < 0 && .a = 1}`, `{nestedSetLeft > 1 && .a = 1}`, `{.a} | avg(nestedSetLeft) > 1`,
	} {
		for kind, plan := range autocompletePlans(t, query) {
			ctx := testPlannerContext(3)
			ctx.RandomFilter = shared.RandomFilter{Max: 3, I: 1, TraceIDRanges: true}
			stmt := evaluating(plan)
			res := renderPlan(t, stmt, ctx)
			if reads, kept := len(tableRead.FindAllString(res, -1)), strings.Count(res, portion)+
				strings.Count(res, traceIDPortionSQLOf("traces_idx.trace_id", 3, 1)); kept < reads {
				t.Errorf("%s %s: %d table reads, %d keep the range:\n%s", kind, query, reads, kept, res)
			}
			ctx.RandomFilter.TraceIDRanges = false
			if res := renderPlan(t, stmt, ctx); strings.Contains(res, "unhex(") {
				t.Errorf("%s %s: hash portion holds a range:\n%s", kind, query, res)
			}
		}
	}
}
