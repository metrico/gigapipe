package clickhouse_transpiler

import (
	"testing"

	"github.com/metrico/qryn/v5/reader/traceql/traceqlconfig"
)

func TestSearchPlansStructuralOperators(t *testing.T) {
	for _, c := range []struct{ query, want string }{
		{`{.a = 1} > {.b = 2}`, `>({.a},{.b})`},
		{`{.a = 1} < {.b = 2}`, `<({.a},{.b})`},
		{`{.a = 1} ~ {.b = 2}`, `~({.a},{.b})`},
		{`{.a = 1} !> {.b = 2}`, `!>({.a},{.b})`},
		{`{.a = 1} !< {.b = 2}`, `!<({.a},{.b})`},
		{`{.a = 1} !~ {.b = 2}`, `!~({.a},{.b})`},
		{`{.a = 1} &> {.b = 2}`, `&>({.a},{.b})`},
		{`{.a = 1} &< {.b = 2}`, `&<({.a},{.b})`},
		{`{.a = 1} &~ {.b = 2}`, `&~({.a},{.b})`},
		{`{.a = 1} > {.b = 2} > {.c = 3}`, `>(>({.a},{.b}),{.c})`},
		{`{.a = 1} > ({.b = 2} > {.c = 3})`, `>({.a},>({.b},{.c}))`},
		{`{.a = 1} || {.b = 2} > {.c = 3} && {.d = 4}`, `and(or({.a},>({.b},{.c})),{.d})`},
		{`{} > {.b = 2}`, `>({},{.b})`},
		{`{.a = 1} >> {.b = 2}`, `>>({.a},{.b})`},
		{`{.a = 1} << {.b = 2}`, `<<({.a},{.b})`},
		{`{.a = 1} !>> {.b = 2}`, `!>>({.a},{.b})`},
		{`{.a = 1} !<< {.b = 2}`, `!<<({.a},{.b})`},
		{`{.a = 1} &>> {.b = 2}`, `&>>({.a},{.b})`},
		{`{.a = 1} &<< {.b = 2}`, `&<<({.a},{.b})`},
		{`{.a = 1} >> {.b = 2} < {.c = 3}`, `<(>>({.a},{.b}),{.c})`},
		{`{} !<< ({.b = 2} >> {.c = 3}) || {.d = 4}`, `or(!<<({},>>({.b},{.c})),{.d})`},
	} {
		t.Run(c.query, func(t *testing.T) {
			_, expr := searchStages(t, planSearch(t, c.query))
			if got := describePlan(t, expr); got != c.want {
				t.Errorf("plan = %s, want %s", got, c.want)
			}
		})
	}
}

// unresolvedAnc is a jump row's ancestor pointer still being set.
const unresolvedAnc = "anc != toFixedString('', 8)"

func TestDefaultAncestryRoundsIs20(t *testing.T) {
	if traceqlconfig.DefaultAncestryRounds != 20 {
		t.Errorf("default ancestry rounds = %d, want 20", traceqlconfig.DefaultAncestryRounds)
	}
}

func TestStructuralQueriesNeedClickHouse249(t *testing.T) {
	ctx := testPlannerContext(3)
	ctx.VersionInfo = map[string]int64{}
	for _, query := range structuralQueries {
		if _, err := planSearch(t, query).Process(ctx); err != errStructuralVersion {
			t.Errorf("%s: error = %v, want %v", query, err, errStructuralVersion)
		}
	}
	for _, query := range plainSearchQueries {
		if _, err := planSearch(t, query).Process(ctx); err != nil {
			t.Errorf("%s: %v", query, err)
		}
	}
}
