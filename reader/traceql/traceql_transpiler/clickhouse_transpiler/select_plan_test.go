package clickhouse_transpiler

import (
	"testing"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
)

// select() filters nothing: it plans no stage, at any position.
func TestSelectStagesPlanNoStage(t *testing.T) {
	for _, c := range []struct {
		query, search, metrics string
	}{
		{`{.a = 1} | select(.x)`, `{.a}`, `{.a}`},
		{`{.a = 1} | select(.x) | count() > 1 | select(duration)`, `{.a}|count() > 1`, `{.a}|count() > 1`},
		{`({.a = 1} | select(.x)) >> {.b = 2}`, `>>({.a},{.b})`, `>>({.a},{.b})`},
		{`select(.x) | {.a = 1}`, `{}|{.a}`, `{}|{.a}`},
		// A lone {} keeps the newest-traces pre-pick.
		{`select(.x)`, `attrless`, `{}`},
		{`{} | select(.x)`, `attrless`, `{}`},
	} {
		t.Run(c.query, func(t *testing.T) {
			_, expr := searchStages(t, planSearch(t, c.query))
			if got := describePlan(t, expr); got != c.search {
				t.Errorf("search plan = %s, want %s", got, c.search)
			}
			_, expr = metricsResult(t, planMetrics(t, c.query))
			got := "{}"
			if expr != nil {
				got = describePlan(t, expr)
			}
			if got != c.metrics {
				t.Errorf("metrics plan = %s, want %s", got, c.metrics)
			}
		})
	}
}

func TestAllSpansIgnoresSelect(t *testing.T) {
	for query, want := range map[string]bool{
		`select(.x)`:               true,
		`{} | select(.x)`:          true,
		`({}) | select(.x, .y)`:    true,
		`{.a = 1} | select(.x)`:    false,
		`select(.x) | count() > 1`: false,
	} {
		if got := AllSpans(mustParseQuery(t, query)); got != want {
			t.Errorf("AllSpans(%s) = %v, want %v", query, got, want)
		}
	}
}

// Search rejects the intrinsics gigapipe cannot read; metrics ignore select().
func TestSelectUnsupportedIntrinsics(t *testing.T) {
	q := mustParseQuery(t, `{} | select(.x, span:parentID)`)
	if _, err := Plan(q); err == nil || err.Error() != "unsupported attribute span:parentID" {
		t.Errorf("search error = %v", err)
	}
	q = mustParseQuery(t, `{} | select(.x, span:parentID) | rate()`)
	if _, err := PlanMetrics(q, countSpans); err != nil {
		t.Errorf("metrics error = %v", err)
	}
}

func TestSelectedKeys(t *testing.T) {
	q, err := traceql_ir.Parse(`{} | select(rootName, duration, trace:rootService, span:duration, traceDuration, trace:id, span:id)`)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := selectedKeys(q)
	if err != nil || len(keys) != 0 {
		t.Errorf("selectedKeys = %v, %v; want none", keys, err)
	}
}
