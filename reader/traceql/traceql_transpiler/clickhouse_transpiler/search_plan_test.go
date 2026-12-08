package clickhouse_transpiler

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	dbversion "github.com/metrico/qryn/v5/reader/utils/dbVersion"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

var plainSearchQueries = []string{
	`{.a = 1}`,
	`{}`,
	`{.a = 1} | count() > 1`,
	`{.a = 1} | avg(.b) > 1`,
	`{.a = 1} && {.b = 2}`,
	`{.a = 1} || {.b = 2}`,
	`{.a = 1} && {.b = 2} || {.c = 3}`,
	`({.a = 1} || {.b = 2}) && {.c = 3}`,
	`({.a = 1} | count() > 1) && {.b = 2}`,
	`count() > 1`,
	`{.a = 1} | count() > 1 | avg(duration) > 1ms | max(.b) < 3`,
	`{nestedSetParent < 0 && .a = 1}`,
	`{nestedSetParent < 0}`,
	`{nestedSetRight - nestedSetLeft = 1 && .a = 1}`,
	`{.a = 1} | by(nestedSetParent) | max(nestedSetLeft) > 1`,
	`{.a = .b}`,
	`{!(.a = 1) || duration > 100}`,
	`{duration * 2 > 1s}`,
	`{.a = 1} | avg(.b + .c) > 1`,
	`{.a = 1} | by(.b) | count() > 1 | coalesce()`,
	`by(.b * 2) | by(duration)`,
}

// oneHopQueries relate spans to their parent or siblings.
var oneHopQueries = []string{
	`{.a = 1} > {.b = 2}`,
	`{.a = 1} !~ {}`,
	`{} &< {.b = 2} || {.c = 3}`,
}

// transitiveQueries relate spans to their ancestors or descendants.
var transitiveQueries = []string{
	`{.a = 1} >> {.b = 2}`,
	`{.a = 1} !<< {}`,
	`{} &>> {.b = 2} && {.c = 3}`,
	`{.a = 1} &<< ({.b = 2} !>> {.c = 3})`,
	`{.a = 1} >> {.b = 2} | sum(.c) > 1`,
	`{.a = .b} >> {.c = nil}`,
}

// structuralQueries hold operators evaluated on the span tree.
var structuralQueries = append(append([]string{}, oneHopQueries...), transitiveQueries...)

var searchQueries = append(append([]string{}, plainSearchQueries...), structuralQueries...)

func testPlannerContext(spss int64) *shared.PlannerContext {
	return &shared.PlannerContext{
		From:                     time.Unix(86390, 0).UTC(),
		To:                       time.Unix(86410, 0).UTC(),
		Limit:                    5,
		SpansPerSpanSet:          spss,
		TracesAttrsTable:         "tempo_traces_attrs_gin",
		TracesAttrsDistTable:     "tempo_traces_attrs_gin_dist",
		TracesTable:              "tempo_traces",
		TracesDistTable:          "tempo_traces_dist",
		TracesNestedSetTable:     "tempo_traces_nested_set",
		TracesNestedSetDistTable: "tempo_traces_nested_set_dist",
		VersionInfo:              map[string]int64{dbversion.CapStructuralQueries: 0},
	}
}

// planSearch plans the ids statement of a search for query.
func planSearch(t *testing.T, query string) shared.SQLRequestPlanner {
	t.Helper()
	return planStatements(t, query).Ids.Statement
}

// planStatements plans both statements of a search for query.
func planStatements(t *testing.T, query string) *SearchPlan {
	t.Helper()
	q, err := traceql_ir.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Plan(q)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

// renderSearch returns the SQL of the ids and data statements of a search.
func renderSearch(t *testing.T, query string, ctx *shared.PlannerContext) (ids, data string) {
	t.Helper()
	plan := planStatements(t, query)
	return renderPlan(t, plan.Ids.Statement, ctx), renderPlan(t, plan.Data, ctx)
}

// searchStages unwraps the planners above the evaluated expression.
func searchStages(t *testing.T, plan shared.SQLRequestPlanner) (stages []string, expr shared.SQLRequestPlanner) {
	t.Helper()
	for {
		switch p := plan.(type) {
		case *StructuralQueryPlanner:
			stages = append(stages, "structural")
			plan = p.Main
		case *IndexLimitPlanner:
			stages = append(stages, "limit")
			plan = p.Main
		case *SearchSpansetPlanner:
			stages = append(stages, "spanset")
			return stages, p.Main
		default:
			t.Fatalf("unexpected planner %T above the search spanset stage", plan)
		}
	}
}

func TestSearchCapsAndLimitsAfterEvaluation(t *testing.T) {
	for _, query := range searchQueries {
		t.Run(query, func(t *testing.T) {
			stages, expr := searchStages(t, planSearch(t, query))
			want := []string{"limit", "spanset"}
			if slices.Contains(structuralQueries, query) {
				want = append([]string{"structural"}, want...)
			}
			if strings.Join(stages, ",") != strings.Join(want, ",") {
				t.Errorf("stages = %v, want %v", stages, want)
			}
			switch expr.(type) {
			case *IndexLimitPlanner, *SearchSpansetPlanner:
				t.Errorf("expression planner is %T", expr)
			}
		})
	}
}

func TestSearchRendersNumberLiterals(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{`{ .foo = .95 }`, `(0.95)`},
		{`{ .foo = -.5 }`, `(-0.5)`},
		{`{ .foo = 5. }`, `(5.0)`},
		{`{ .foo = 1e3 }`, `(1000.0)`},
		{`{ duration > .5s }`, `duration) > (500000000)`},
		{`{ duration > 5.s }`, `duration) > (5000000000)`},
		{`{ duration > 1d }`, `duration) > (86400000000000)`},
		{`{ duration > 1h30m }`, `duration) > (5400000000000)`},
		{`{ duration > -1d }`, `duration) > (-86400000000000)`},
		{`{ duration * 2 > 1d }`, `toFloat64(8.64e+13)`},
		{`{} | avg(duration) > 1d`, `toFloat64(8.64e+13)`},
		{`{} | avg(duration) > 1h30m`, `toFloat64(5.4e+12)`},
		{`{} | avg(duration) > -1d`, `toFloat64(-8.64e+13)`},
		{`{} | count() > -.5`, `-0.5`},
	} {
		t.Run(tc.query, func(t *testing.T) {
			if res := renderPlan(t, planSearch(t, tc.query), testPlannerContext(7)); !strings.Contains(res, tc.want) {
				t.Errorf("want %s in %s", tc.want, res)
			}
		})
	}
}

func TestSearchReadsTheKeyOfAQuotedName(t *testing.T) {
	for query, want := range map[string]string{
		`{ ."5xx" = 1 }`:             `(key) == ('5xx')`,
		`{ span."http status" = 1 }`: `(key) == ('http status')`,
		`{ ."a'b" = 1 }`:             `(key) == ('a\'b')`,
		`{ ."" = 1 }`:                `(key) == ('')`,
	} {
		t.Run(query, func(t *testing.T) {
			if res := renderPlan(t, planSearch(t, query), testPlannerContext(7)); !strings.Contains(res, want) {
				t.Errorf("want %s in %s", want, res)
			}
		})
	}
}

// Result attributes are named as a query writes them, and read the plain key.
func TestSearchNamesResultsAsInAQuery(t *testing.T) {
	for query, want := range map[string][]string{
		`{} | by(."http status")`:  {`'by(."http status")'`, `'http status'`},
		`{} | avg(span."a b") > 1`: {`'avg(span."a b")'`, `'a b'`},
		`{} | by(.foo)`:            {`'by(.foo)'`, `'foo'`},
	} {
		t.Run(query, func(t *testing.T) {
			res := renderPlan(t, planSearch(t, query), testPlannerContext(7))
			for _, w := range want {
				if !strings.Contains(res, w) {
					t.Errorf("want %s in %s", w, res)
				}
			}
		})
	}
}

// renderPlan returns the SQL of planner under ctx.
func renderPlan(t *testing.T, planner shared.SQLRequestPlanner, ctx *shared.PlannerContext) string {
	t.Helper()
	req, err := planner.Process(ctx)
	if err != nil {
		t.Fatal(err)
	}
	res, err := req.String(sql.DefaultCtx())
	if err != nil {
		t.Fatal(err)
	}
	return res
}
