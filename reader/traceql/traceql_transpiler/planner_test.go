package traceql_transpiler

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/traceql_parser"
)

type stubCH struct {
	mu         sync.Mutex
	db         *sql.DB
	queries    []string
	complexity int64
	rows       []string
}

func newStubCH(complexity int64, rows []string) *stubCH {
	s := &stubCH{complexity: complexity, rows: rows}
	s.db = sql.OpenDB(stubConnector{s: s})
	return s
}

func (s *stubCH) GetName() string { return "stub" }

func (s *stubCH) QueryCtx(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	s.mu.Lock()
	s.queries = append(s.queries, query)
	s.mu.Unlock()
	return s.db.QueryContext(ctx, query, args...)
}

func (s *stubCH) ExecCtx(context.Context, string, ...any) error { return nil }
func (s *stubCH) Conn(ctx context.Context) (*sql.Conn, error)   { return s.db.Conn(ctx) }
func (s *stubCH) Begin() (*sql.Tx, error)                       { return s.db.Begin() }
func (s *stubCH) Close()                                        { _ = s.db.Close() }

func (s *stubCH) recordedQueries() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.queries)
}

type stubConnector struct{ s *stubCH }

func (c stubConnector) Connect(context.Context) (driver.Conn, error) { return stubConn{s: c.s}, nil }
func (c stubConnector) Driver() driver.Driver                        { return stubDriver{} }

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type stubConn struct{ s *stubCH }

func (stubConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (stubConn) Close() error                        { return nil }
func (stubConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }

func (c stubConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(strings.ToLower(query), "count(") {
		return &stubRows{vals: []any{c.s.complexity}, col: "complexity"}, nil
	}
	vals := make([]any, len(c.s.rows))
	for i, r := range c.s.rows {
		vals[i] = r
	}
	return &stubRows{vals: vals, col: "val"}, nil
}

type stubRows struct {
	col  string
	vals []any
	idx  int
}

func (r *stubRows) Columns() []string { return []string{r.col} }
func (r *stubRows) Close() error      { return nil }
func (r *stubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.vals) {
		return io.EOF
	}
	dest[0] = r.vals[r.idx]
	r.idx++
	return nil
}

func collectChan(ch chan []string) []string {
	var out []string
	for batch := range ch {
		out = append(out, batch...)
	}
	return out
}

func testPlannerContext(db *stubCH) *shared.PlannerContext {
	from := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	return &shared.PlannerContext{
		From:                 from,
		To:                   to,
		Limit:                2000,
		Ctx:                  context.Background(),
		CHDb:                 db,
		TracesKVDistTable:    "tempo_traces_kv_dist",
		TracesAttrsDistTable: "tempo_traces_attrs_gin_dist",
		TracesKVTable:        "tempo_traces_kv",
		TracesAttrsTable:     "tempo_traces_attrs_gin",
	}
}

func TestPlanValuesV2NilScriptReturnsTagValuesNotNames(t *testing.T) {
	db := newStubCH(0, []string{"checkout", "gateway"})
	defer db.Close()

	proc, err := PlanValuesV2(nil, "service.name")
	if err != nil {
		t.Fatalf("PlanValuesV2(nil, %q) failed: %v", "service.name", err)
	}

	ch, err := proc.Process(testPlannerContext(db))
	if err != nil {
		t.Fatalf("Process failed: %v", err)
	}
	got := collectChan(ch)
	want := []string{"checkout", "gateway"}
	if !slices.Equal(got, want) {
		t.Fatalf("got values %v, want %v", got, want)
	}

	queries := db.recordedQueries()
	if len(queries) != 1 {
		t.Fatalf("expected 1 SQL query, got %d: %v", len(queries), queries)
	}
	sqlStr := queries[0]
	if !strings.Contains(sqlStr, "DISTINCT val") {
		t.Errorf("expected query to select DISTINCT val, got: %s", sqlStr)
	}
	if strings.Contains(sqlStr, "DISTINCT key") {
		t.Errorf("query must not select DISTINCT key (tag names): %s", sqlStr)
	}
	if !strings.Contains(sqlStr, "'service.name'") {
		t.Errorf("expected query to filter key = 'service.name', got: %s", sqlStr)
	}
}

func TestPlanValuesV2ComplexFallbackPreservesKey(t *testing.T) {
	db := newStubCH(COMPLEXITY_THRESHOLD, []string{"checkout"})
	defer db.Close()

	script, err := traceql_parser.Parse(`{resource.env="prod"}`)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	proc, err := PlanValuesV2(script, "service.name")
	if err != nil {
		t.Fatalf("PlanValuesV2 failed: %v", err)
	}

	ch, err := proc.Process(testPlannerContext(db))
	if err != nil {
		t.Fatalf("Process failed: %v", err)
	}
	got := collectChan(ch)
	if !slices.Equal(got, []string{"checkout"}) {
		t.Fatalf("got %v, want [checkout]", got)
	}

	queries := db.recordedQueries()
	if len(queries) != 2 {
		t.Fatalf("expected complexity + values SQL queries, got %d: %v", len(queries), queries)
	}
	if !strings.Contains(queries[1], "DISTINCT val") {
		t.Errorf("complex fallback query expected DISTINCT val, got: %s", queries[1])
	}
	if strings.Contains(queries[1], "DISTINCT key") {
		t.Errorf("complex fallback query must not select DISTINCT key: %s", queries[1])
	}
	if !strings.Contains(queries[1], "'service.name'") {
		t.Errorf("complex fallback query lost target key 'service.name': %s", queries[1])
	}
}

func TestPlanTagsV2NilScriptReturnsTagNames(t *testing.T) {
	db := newStubCH(0, []string{"service.name", "http.method"})
	defer db.Close()

	proc, err := PlanTagsV2(nil)
	if err != nil {
		t.Fatalf("PlanTagsV2(nil) failed: %v", err)
	}
	ch, err := proc.Process(testPlannerContext(db))
	if err != nil {
		t.Fatalf("Process failed: %v", err)
	}
	if got := collectChan(ch); !slices.Equal(got, []string{"service.name", "http.method"}) {
		t.Fatalf("got %v", got)
	}
	queries := db.recordedQueries()
	if len(queries) != 1 || !strings.Contains(queries[0], "DISTINCT key") {
		t.Fatalf("expected 1 query selecting DISTINCT key, got: %v", queries)
	}
}
