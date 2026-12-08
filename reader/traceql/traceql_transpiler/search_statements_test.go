package traceql_transpiler

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/model"
	"github.com/metrico/qryn/v5/reader/traceql/traceql_transpiler/clickhouse_transpiler"
)

// statementRows are the rows of one statement, followed by err.
type statementRows struct {
	columns int
	rows    [][]driver.Value
	err     error
}

func (r *statementRows) Columns() []string { return make([]string, r.columns) }
func (r *statementRows) Close() error      { return nil }
func (r *statementRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		if r.err != nil {
			return r.err
		}
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

// statementsDB answers each query with the next of results.
type statementsDB struct {
	model.ISqlxDB
	db      *sql.DB
	results []*statementRows
	queries int
}

func (d *statementsDB) QueryCtx(ctx context.Context, query string, _ ...any) (*sql.Rows, error) {
	return d.db.QueryContext(ctx, query)
}
func (d *statementsDB) Connect(context.Context) (driver.Conn, error) {
	return statementsConn{db: d}, nil
}
func (d *statementsDB) Driver() driver.Driver { return nil }

type statementsConn struct {
	driver.Conn
	db *statementsDB
}

func (c statementsConn) Close() error { return nil }
func (c statementsConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	res := c.db.results[c.db.queries]
	c.db.queries++
	return res, nil
}

// idsRows and dataRows are the results of a search's two statements.
func idsRows(err error, rows ...[]driver.Value) *statementRows {
	return &statementRows{9, rows, err}
}

func dataRows(err error, rows ...[]driver.Value) *statementRows {
	return &statementRows{10, rows, err}
}

func foundRow(id byte, newest int64) []driver.Value {
	raw := string([]byte{id})
	return []driver.Value{strings.Repeat(raw, 16), []string{strings.Repeat(raw, 8)},
		[][]string{{spanHex(id)}}, []int64{int64(id)},
		[][]string{{"count()"}}, [][]string{{"int"}}, [][]float64{{float64(id)}}, [][]string{{""}}, newest}
}

func dataRow(id byte, start int64) []driver.Value {
	return []driver.Value{spanHex(id) + spanHex(id), []string{spanHex(id)}, []int64{5}, []int64{start},
		start, int64(0), "svc", "root", [][]string{{"a"}}, [][]string{{"1"}}}
}

func spanHex(id byte) string { return strings.Repeat("0"+string('0'+rune(id)), 8) }

func runSearch(t *testing.T, results ...*statementRows) ([]model.TraceInfo, int, error) {
	t.Helper()
	plan, err := clickhouse_transpiler.Plan(parse(t, `{.a = 1}`))
	if err != nil {
		t.Fatal(err)
	}
	db := &statementsDB{results: results}
	db.db = sql.OpenDB(db)
	t.Cleanup(func() { db.db.Close() })
	res, err := (&TraceQLRequestProcessor{plan}).read(&shared.PlannerContext{Ctx: t.Context(), CHDb: db})
	return res, db.queries, err
}

// Traces come in the data statement's order, each with its own spansets and rank.
func TestSearchJoinsItsStatements(t *testing.T) {
	res, _, err := runSearch(t, idsRows(nil, foundRow(1, 30), foundRow(2, 20)), dataRows(nil, dataRow(2, 9), dataRow(1, 8)))
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 2 {
		t.Fatalf("got %d traces, want 2", len(res))
	}
	for i, want := range []struct {
		id     byte
		newest int64
	}{{2, 20}, {1, 30}} {
		trace := res[i]
		if trace.TraceID != spanHex(want.id)+spanHex(want.id) || trace.Newest != want.newest {
			t.Errorf("trace %d is %s with rank %d", i, trace.TraceID, trace.Newest)
		}
		if set := trace.SpanSet; set.Matched != int(want.id) || len(set.Attributes) != 1 ||
			len(set.Spans) != 1 || set.Spans[0].SpanID != spanHex(want.id) || len(set.Spans[0].Attributes) != 1 {
			t.Errorf("trace %d has spanset %+v", i, set)
		}
	}
}

func TestSearchWithoutIdsSkipsTheDataStatement(t *testing.T) {
	res, queries, err := runSearch(t, idsRows(nil))
	if err != nil || len(res) != 0 || queries != 1 {
		t.Errorf("got %d traces, %d queries, error %v; want 0, 1, nil", len(res), queries, err)
	}
}

func TestSearchFailsWhenAStatementFailsMidway(t *testing.T) {
	boom := errors.New("boom")
	for name, results := range map[string][]*statementRows{
		"ids":  {idsRows(boom, foundRow(1, 1))},
		"data": {idsRows(nil, foundRow(1, 1)), dataRows(boom, dataRow(1, 1))},
	} {
		if res, queries, err := runSearch(t, results...); !errors.Is(err, boom) || res != nil || queries != len(results) {
			t.Errorf("%s: got %v, %d queries, error %v", name, res, queries, err)
		}
	}
}
