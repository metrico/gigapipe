package clickhouse_transpiler

import (
	"slices"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
)

// autocompletePlans plans tags v2 and values v2 of key x for query.
func autocompletePlans(t *testing.T, query string) map[string]shared.SQLRequestPlanner {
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
	return map[string]shared.SQLRequestPlanner{"tags": tags, "values": values}
}

// unwrapAutocompletePlan unwraps an autocomplete plan down to its evaluated expression.
func unwrapAutocompletePlan(t *testing.T, plan shared.SQLRequestPlanner) (structural bool, expr shared.SQLRequestPlanner) {
	t.Helper()
	if s, ok := plan.(*StructuralQueryPlanner); ok {
		structural = true
		plan = s.Main
	}
	switch p := plan.(type) {
	case *SelectTagsPlanner:
		return structural, p.Result
	case *SelectValuesPlanner:
		return structural, p.Result
	}
	t.Fatalf("autocomplete plan is %T", plan)
	return false, nil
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
		if _, ok := tags.(*AllTagsRequestPlanner); !ok {
			t.Errorf("tags v2 of %q is %T, want every key", query, tags)
		}
		values, err := PlanValuesV2(q, "x")
		if err != nil {
			t.Fatal(err)
		}
		if v, ok := values.(*AllValuesRequestPlanner); !ok || v.Key != "x" {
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
				got, want := renderPlan(t, plan, testPlannerContext(7)), renderPlan(t, bares[kind], testPlannerContext(7))
				if got != want {
					t.Errorf("got:\n%s\nwant:\n%s", got, want)
				}
			})
		}
	}
}
