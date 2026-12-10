package clickhouse_transpiler

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// A slice inside testPlannerContext's range, and the bounds a read over it renders.
var (
	sliceFrom, sliceTo = time.Unix(86400, 0).UTC(), time.Unix(86410, 0).UTC()
	sliceFromBound     = "timestamp_ns) > (86400000000000)"
	sliceToBound       = "timestamp_ns) <= (86410000000000)"
)

// sliceContext is a request over the slice's candidates of query.
func sliceContext(t *testing.T, query string, cluster bool) (*SearchPlan, *shared.PlannerContext) {
	t.Helper()
	plan := planStatements(t, query)
	ctx := testPlannerContext(3)
	ctx.IsCluster = cluster
	ctx.TracesCandidates = plan.Candidates(sliceFrom, sliceTo)
	return plan, ctx
}

// A lone {} at limit 0 picks every trace.
func TestLoneSelectorAtLimitZeroHasNoLimit(t *testing.T) {
	ctx := testPlannerContext(3)
	ctx.Limit = 0
	for _, query := range []string{`{}`, `{} | select(.x)`} {
		s := renderPlan(t, planSearch(t, query), ctx)
		if strings.Contains(s, "LIMIT 0") {
			t.Errorf("%s: %s", query, s)
		}
	}
}

// Candidates are the union of the query's leaf selectors over the slice, each
// from its own source; a selector or pipeline reading every span reads the
// spans table alone.
func TestCandidatesReadEveryLeafFromItsSource(t *testing.T) {
	const attrs, spans = "tempo_traces_attrs_gin", "tempo_traces as traces"
	for _, tc := range []struct {
		query    string
		sources  []string
		excluded []string
		reads    int
	}{
		{`{.a = 1}`, []string{attrs}, []string{spans}, 1},
		{`{.a = 1} >> {.b = 2}`, []string{attrs}, []string{spans}, 2},
		{`{.a = 1} !>> {.b = 2}`, []string{attrs}, []string{spans}, 2},
		{`{.a = 1} && {.b = 2}`, []string{attrs}, []string{spans}, 2},
		{`{.a = 1} || {.b = 2}`, []string{attrs}, []string{spans}, 2},
		{`{.a = 1} | {.b = 2}`, []string{attrs}, []string{spans}, 2},
		{`({.a = 1} | count() > 1) >> {.b = 2}`, []string{attrs}, []string{spans}, 2},
		{`{.a = 1} | count() > 2`, []string{attrs}, []string{spans}, 1},
		{`{.a = 1} | select(.x)`, []string{attrs}, []string{spans}, 1},
		{`{.a = .b}`, []string{attrs}, nil, 1},
		{`{}`, []string{spans}, []string{attrs}, 1},
		{`{} | select(.x)`, []string{spans}, []string{attrs}, 1},
		{`select(.x)`, []string{spans}, []string{attrs}, 1},
		{`count() > 2`, []string{spans}, []string{attrs}, 1},
		{`by(.a)`, []string{spans}, []string{attrs}, 1},
		{`by(.a) | count() > 2`, []string{spans}, []string{attrs}, 1},
		{`{} >> {.b = 2}`, []string{spans}, []string{attrs}, 1},
		{`{.a = 1} >> ({} | count() > 2)`, []string{spans}, []string{attrs}, 1},
	} {
		t.Run(tc.query, func(t *testing.T) {
			_, ctx := sliceContext(t, tc.query, false)
			s := renderPlan(t, ctx.TracesCandidates, ctx)
			for _, want := range tc.sources {
				if !strings.Contains(s, want) {
					t.Errorf("no %s:\n%s", want, s)
				}
			}
			for _, not := range tc.excluded {
				if strings.Contains(s, not) {
					t.Errorf("reads %s:\n%s", not, s)
				}
			}
			if got := strings.Count(s, "UNION DISTINCT") + 1; got != tc.reads {
				t.Errorf("%d reads, want %d:\n%s", got, tc.reads, s)
			}
			if !strings.Contains(s, sliceFromBound) || !strings.Contains(s, sliceToBound) {
				t.Errorf("not over the slice:\n%s", s)
			}
			if strings.Contains(s, "86390000000000") {
				t.Errorf("over the request:\n%s", s)
			}
		})
	}
}

// The newest-candidate read takes the latest start and the count of every
// leaf's matches over its range, from the leaves' sources (Distributed tables on
// a cluster), with no settings.
func TestNewestCandidateStatement(t *testing.T) {
	for _, tc := range []struct {
		query   string
		cluster bool
		source  string
		reads   int
	}{
		{`{kind = server && duration > 1s}`, false, "FROM tempo_traces_attrs_gin", 1},
		{`{kind = server && duration > 1s}`, true, "FROM tempo_traces_attrs_gin_dist as traces_idx", 1},
		{`{.a = 1} >> {.b = 2}`, true, "FROM tempo_traces_attrs_gin_dist as traces_idx", 2},
		{`{.a = .b}`, false, "FROM tempo_traces_attrs_gin", 1},
		{`{}`, false, "FROM tempo_traces as traces", 1},
		{`{}`, true, "FROM tempo_traces_dist as traces", 1},
	} {
		t.Run(fmt.Sprintf("%s cluster %v", tc.query, tc.cluster), func(t *testing.T) {
			plan, ctx := sliceContext(t, tc.query, tc.cluster)
			ctx.TracesCandidates = nil
			s := renderPlan(t, plan.NewestCandidate(sliceFrom, sliceTo), ctx)
			for _, want := range []string{tc.source, "max(timestamp_ns)", "count()", sliceFromBound, sliceToBound} {
				if !strings.Contains(s, want) {
					t.Errorf("no %q:\n%s", want, s)
				}
			}
			if got := strings.Count(s, "UNION ALL") + 1; got != tc.reads {
				t.Errorf("%d reads, want %d:\n%s", got, tc.reads, s)
			}
			for _, not := range []string{"SETTINGS", "86390000000000", candidatesIn} {
				if strings.Contains(s, not) {
					t.Errorf("has %q:\n%s", not, s)
				}
			}
		})
	}
}

// The newest-candidate read doesn't group rows into spans. It reads the rows
// passing each leaf's row filter: the rows of a term that reads a key unless
// the condition holds without one, and the duration terms the condition
// requires, which hold on every row of a span or none.
func TestNewestCandidateReadsRowsWithoutGrouping(t *testing.T) {
	for _, tc := range []struct {
		query string
		has   []string
		not   []string
	}{
		{`{duration > 1s}`, []string{"(traces_idx.duration) > (1000000000)"}, []string{"key"}},
		{`{kind = server && duration > 1s}`,
			[]string{"(key) == ('kind')", "(val) == ('server')", "(traces_idx.duration) > (1000000000)"}, nil},
		{`{kind = server || duration > 1s}`, nil, []string{"key", "duration"}},
		{`{(.a = "x" || .b = "y") && duration > 1s}`,
			[]string{"(key) == ('a')", "(key) == ('b')", "(traces_idx.duration) > (1000000000)"}, nil},
		{`{.a = .b}`, nil, []string{"key", "duration"}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			plan, ctx := sliceContext(t, tc.query, true)
			ctx.TracesCandidates = nil
			s := renderPlan(t, plan.NewestCandidate(sliceFrom, sliceTo), ctx)
			for _, not := range append([]string{"GROUP BY", "HAVING", "groupBitOr"}, tc.not...) {
				if strings.Contains(s, not) {
					t.Errorf("has %q:\n%s", not, s)
				}
			}
			for _, want := range tc.has {
				if !strings.Contains(s, want) {
					t.Errorf("no %q:\n%s", want, s)
				}
			}
		})
	}
}

// The extent read covers the candidates' spans over the request's range, one row
// per shard, from Distributed tables on a cluster, with no statement settings.
func TestExtentStatement(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cluster bool
		table   string
		in      string
	}{
		{"single node", false, "FROM tempo_traces as traces", " IN "},
		{"cluster", true, "FROM tempo_traces_dist as traces", " GLOBAL IN "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, ctx := sliceContext(t, `{.a = 1} >> {.b = 2}`, tc.cluster)
			s := renderPlan(t, &ExtentPlanner{}, ctx)
			for _, want := range []string{tc.table, tc.in, "shardNum()", "GROUP BY shard",
				"min(timestamp_ns)", "max(timestamp_ns)", "count()", "uniqExact(trace_id)"} {
				if !strings.Contains(s, want) {
					t.Errorf("no %q:\n%s", want, s)
				}
			}
			if !strings.Contains(s, "WHERE ((timestamp_ns) > (86390000000000))") {
				t.Errorf("not over the request:\n%s", s)
			}
			for _, not := range []string{"SETTINGS", "cluster(", "cityHash64"} {
				if strings.Contains(s, not) {
					t.Errorf("has %q:\n%s", not, s)
				}
			}
		})
	}
}

// candidatesIn is the condition an operand read keeps the candidates by.
const candidatesIn = "IN ( SELECT trace_id FROM (SELECT trace_id FROM ("

// Every operand read of the evaluation keeps the candidates, with GLOBAL IN on a
// cluster.
func TestCandidatesOnEveryOperandRead(t *testing.T) {
	for _, tc := range []struct {
		query    string
		cluster  bool
		operands int
		cond     string
	}{
		{`{.a = 1} && {.b = 2}`, false, 2, candidatesIn},
		{`{.a = 1} && {.b = 2}`, true, 2, "GLOBAL " + candidatesIn},
		{`{.a = 1} | count() > 2`, false, 1, candidatesIn},
		{`{.a = .b}`, true, 1, "GLOBAL " + candidatesIn},
		{`{.a = 1} >> {.b = 2}`, false, 2, candidatesIn},
		{`{.a = 1} !>> {.b = 2}`, false, 2, candidatesIn},
		{`{.a = 1} >> {.b = 2}`, true, 2, "GLOBAL " + candidatesIn},
		{`{} >> {.b = 2}`, true, 2, "GLOBAL " + candidatesIn},
	} {
		t.Run(tc.query+" cluster "+strconv.FormatBool(tc.cluster), func(t *testing.T) {
			plan, ctx := sliceContext(t, tc.query, tc.cluster)
			s := renderPlan(t, plan.Ids.Statement, ctx)
			if got := strings.Count(s, tc.cond); got < tc.operands {
				t.Errorf("%d candidate conditions, want at least %d:\n%s", got, tc.operands, s)
			}
			if strings.Contains(s, "cityHash64") {
				t.Errorf("hash condition:\n%s", s)
			}
		})
	}
}

// A lone {} picks its traces among the candidates, by their newest span in the
// context's range.
func TestLoneSelectorPicksAmongTheCandidates(t *testing.T) {
	for _, query := range []string{`{}`, `({})`, `{} | select(.x)`} {
		t.Run(query, func(t *testing.T) {
			plan, ctx := sliceContext(t, query, false)
			req, err := plan.Ids.Statement.Process(ctx)
			if err != nil {
				t.Fatal(err)
			}
			s, err := req.String(sql.DefaultCtx())
			if err != nil {
				t.Fatal(err)
			}
			picked, _, found := strings.Cut(s, "GROUP BY trace_id ORDER BY max(timestamp_ns)")
			if !found || !strings.Contains(picked, "attrless_trace_ids as (") || !strings.Contains(picked, candidatesIn) {
				t.Errorf("no candidates in attrless_trace_ids:\n%s", s)
			}
			if strings.Contains(s, "cityHash64") {
				t.Errorf("hash condition:\n%s", s)
			}
		})
	}
}

// Without candidates a statement reads the whole range.
func TestNoCandidatesReadTheWholeRange(t *testing.T) {
	s := renderPlan(t, planSearch(t, `{.a = 1} >> {.b = 2}`), testPlannerContext(3))
	if strings.Contains(s, candidatesIn) {
		t.Errorf("candidates in a whole-range read:\n%s", s)
	}
}

// Check rejects what a statement would, before any read.
func TestSearchPlanCheckRejectsAnUnsupportedServer(t *testing.T) {
	ctx := testPlannerContext(3)
	ctx.VersionInfo = nil
	if err := planStatements(t, `{.a = 1} >> {.b = 2}`).Check(ctx); err != errStructuralVersion {
		t.Errorf("structural: %v", err)
	}
	if err := planStatements(t, `{.a = 1}`).Check(ctx); err != nil {
		t.Errorf("plain: %v", err)
	}
}

// Metrics take no candidates, and autocomplete reads hash portions.
func TestOnlySearchReadsCandidates(t *testing.T) {
	const query = `{.a = 1} >> {.b = 2}`
	ctx := testPlannerContext(3)
	plan := planMetrics(t, query)
	for _, statement := range []shared.SQLRequestPlanner{plan.Ids.Statement, plan.Metrics} {
		if s := renderPlan(t, statement, ctx); strings.Contains(s, candidatesIn) || strings.Contains(s, "cityHash64") {
			t.Errorf("metrics:\n%s", s)
		}
	}
	q, err := traceql_ir.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	tags, err := PlanTagsV2(q)
	if err != nil {
		t.Fatal(err)
	}
	ctx.RandomFilter = shared.RandomFilter{Max: 3, I: 1}
	if s := renderPlan(t, tags.Ids.Statement, ctx); !strings.Contains(s, "cityHash64") || strings.Contains(s, candidatesIn) {
		t.Errorf("autocomplete:\n%s", s)
	}
}

// A slice's date bounds are one UTC day wider than its range each way, in any
// reader time zone.
func TestSliceDateBoundsDoNotDependOnTheReaderZone(t *testing.T) {
	bound := regexp.MustCompile(`date\) (>=|<=) \('([0-9-]+)'\)`)
	from := time.Date(2026, 11, 6, 17, 0, 0, 0, time.UTC)
	for _, offset := range []int{0, 8, -8, 14, -12} {
		zone := time.FixedZone("reader", offset*3600)
		for _, query := range []string{`{.a = 1} >> {.b = 2}`, `{.a = .b}`, `{.a = 1} | select(.b)`} {
			ctx := testPlannerContext(3)
			ctx.From, ctx.To = from.In(zone), from.Add(time.Minute).In(zone)
			ctx.TracesCandidates = planStatements(t, query).Candidates(ctx.From, ctx.To)
			ids, data := renderSearch(t, query, ctx)
			res := ids + data
			bounds := bound.FindAllStringSubmatch(res, -1)
			if len(bounds) == 0 {
				t.Fatalf("offset %d %s: no date bounds:\n%s", offset, query, res)
			}
			for _, b := range bounds {
				want := map[string]string{">=": "2026-11-05", "<=": "2026-11-07"}[b[1]]
				if b[2] != want {
					t.Errorf("offset %d %s: date %s %s, want %s", offset, query, b[1], b[2], want)
				}
			}
		}
	}
}
