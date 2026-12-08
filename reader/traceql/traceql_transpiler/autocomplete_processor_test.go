package traceql_transpiler

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/model"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	"github.com/metrico/qryn/v5/reader/traceql/traceql_transpiler/clickhouse_transpiler"
)

func parse(t *testing.T, query string) *traceql_ir.Query {
	t.Helper()
	if query == "" {
		return nil
	}
	q, err := traceql_ir.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// Queries that select every span read every key or value in range, without a complexity estimate.
func TestAutocompleteWithoutSelectorReadsEveryKeyAndValue(t *testing.T) {
	for _, query := range []string{``, `{}`, `({})`} {
		tags, err := PlanTagsV2(parse(t, query))
		if err != nil {
			t.Fatal(err)
		}
		p, ok := tags.(*autocompleteRequestProcessor)
		if !ok {
			t.Fatalf("tags v2 of %q is %T", query, tags)
		}
		if _, ok := p.main.(*clickhouse_transpiler.AllTagsRequestPlanner); !ok {
			t.Errorf("tags v2 of %q reads %T", query, p.main)
		}

		values, err := PlanValuesV2(parse(t, query), "k")
		if err != nil {
			t.Fatal(err)
		}
		p, ok = values.(*autocompleteRequestProcessor)
		if !ok {
			t.Fatalf("values v2 of %q is %T", query, values)
		}
		if v, ok := p.main.(*clickhouse_transpiler.AllValuesRequestPlanner); !ok || v.Key != "k" {
			t.Errorf("values v2 of %q reads %#v, want every value of k", query, p.main)
		}
	}
}

// Filtered queries read their result spans, by complexity portions when costly.
func TestAutocompleteWithSelectorEstimatesComplexity(t *testing.T) {
	for _, query := range []string{`{.a = 1}`, `{.a = 1} || {.b = 2}`, `{} >> {.b = 2}`} {
		for kind, plan := range map[string]func(*traceql_ir.Query) (shared.GenericTraceRequestProcessor[string], error){
			"tags": PlanTagsV2,
			"values": func(q *traceql_ir.Query) (shared.GenericTraceRequestProcessor[string], error) {
				return PlanValuesV2(q, "k")
			},
		} {
			res, err := plan(parse(t, query))
			if err != nil {
				t.Fatalf("%s %s: %v", kind, query, err)
			}
			e, ok := res.(*TraceQLComplexityEvaluator[string])
			if !ok {
				t.Fatalf("%s %s is %T", kind, query, res)
			}
			if _, ok := e.complexRequestProcessor.(*complexAutocompleteRequestProcessor); !ok {
				t.Errorf("%s %s: complex processor is %T", kind, query, e.complexRequestProcessor)
			}
			if _, ok := e.simpleRequestProcessor.(*autocompleteRequestProcessor); !ok {
				t.Errorf("%s %s: simple processor is %T", kind, query, e.simpleRequestProcessor)
			}
		}
	}
}

// suggestionsDB answers each query with the next of reads and fails with err after its rows.
type suggestionsDB struct {
	model.ISqlxDB
	db    *sql.DB
	reads [][]string
	err   error
	// queries counts the queries sent, scanned the rows read.
	queries, scanned int
	// cancelled is whether the last query was cancelled when its rows closed.
	cancelled bool
}

func (d *suggestionsDB) QueryCtx(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return d.db.QueryContext(ctx, query, args...)
}

func (d *suggestionsDB) Connect(context.Context) (driver.Conn, error) {
	return suggestionsConn{db: d}, nil
}
func (d *suggestionsDB) Driver() driver.Driver { return nil }

type suggestionsConn struct {
	driver.Conn
	db *suggestionsDB
}

func (c suggestionsConn) Close() error { return nil }

func (c suggestionsConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	rows := &suggestionsRows{ctx: ctx, db: c.db, values: c.db.reads[c.db.queries]}
	c.db.queries++
	return rows, nil
}

type suggestionsRows struct {
	ctx    context.Context
	db     *suggestionsDB
	values []string
}

func (r *suggestionsRows) Columns() []string { return []string{"val"} }

func (r *suggestionsRows) Close() error {
	r.db.cancelled = r.ctx.Err() != nil
	return nil
}

func (r *suggestionsRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		if r.db.err != nil {
			return r.db.err
		}
		return io.EOF
	}
	dest[0], r.values = r.values[0], r.values[1:]
	r.db.scanned++
	return nil
}

// suggest runs an autocomplete request, by portions when reads has several.
func suggest(t *testing.T, db *suggestionsDB, limit int64, maxBytes int) ([]string, error) {
	t.Helper()
	db.db = sql.OpenDB(db)
	t.Cleanup(func() { db.db.Close() })
	ctx := &shared.PlannerContext{Ctx: t.Context(), CHDb: db, Limit: limit, AutocompleteMaxBytes: maxBytes}
	main := &clickhouse_transpiler.AllTagsRequestPlanner{}
	var ch chan []string
	var err error
	if len(db.reads) == 1 {
		ch, err = (&autocompleteRequestProcessor{main: main}).Process(ctx)
	} else {
		ch, err = (&complexAutocompleteRequestProcessor{main: main}).Process(ctx, int64(len(db.reads)))
	}
	if err != nil {
		return nil, err
	}
	return <-ch, nil
}

// Each read holds what ClickHouse sends for it: up to limit values in order,
// the last of which may be the first one past maxBytes.
func TestSuggestionsDontDependOnPortions(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limit    int64
		maxBytes int
		reads    [][]string
		want     []string
	}{
		{"distinct and sorted", 10, 0, [][]string{{"b", "d"}, {"a", "b", "c"}}, []string{"a", "b", "c", "d"}},
		{"limit", 3, 0, [][]string{{"b", "d"}, {"a", "b", "c"}}, []string{"a", "b", "c"}},
		{"exactly the cap", 10, 5, [][]string{{"aaa"}, {"bb"}}, []string{"aaa", "bb"}},
		{"a full portion doesn't hide a later one", 10, 4, [][]string{{"cc", "dd"}, {"aa", "bb"}}, []string{"aa", "bb"}},
		{"the cap counts only values within limit", 2, 4, [][]string{{"c", "ddd"}, {"a", "b"}}, []string{"a", "b"}},
		{"nothing after the first value that doesn't fit", 10, 4, [][]string{{"a", "bbbb"}, {"c"}, {"d"}}, []string{"a"}},
		{"a first value over the cap", 10, 4, [][]string{{"aaaaa"}, {"b"}}, nil},
		{"a value over the cap moved past limit", 2, 4, [][]string{{"b", "ccccc"}, {"a"}}, []string{"a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reversed := slices.Clone(tc.reads)
			slices.Reverse(reversed)
			for _, reads := range [][][]string{tc.reads, reversed} {
				db := &suggestionsDB{reads: reads}
				got, err := suggest(t, db, tc.limit, tc.maxBytes)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, tc.want) {
					t.Errorf("portions %v = %v, want %v", reads, got, tc.want)
				}
				if db.queries != len(reads) {
					t.Errorf("read %d portions, want %d", db.queries, len(reads))
				}
			}
		})
	}
}

// A read that goes on past the cap is cancelled before its rows close.
func TestSuggestionsCancelAReadPastMaxBytes(t *testing.T) {
	db := &suggestionsDB{reads: [][]string{{"c", "a", "bbb", "d", "e", "f"}}}
	got, err := suggest(t, db, 10, 4)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a", "bbb"}; !slices.Equal(got, want) {
		t.Errorf("suggestions = %v, want %v", got, want)
	}
	if !db.cancelled || db.scanned != 4 {
		t.Errorf("cancelled = %v after %d rows, want true after 4", db.cancelled, db.scanned)
	}
}

// A read that ends at the cap keeps its connection.
func TestSuggestionsDontCancelAFinishedRead(t *testing.T) {
	db := &suggestionsDB{reads: [][]string{{"aa", "bbbb"}}}
	if _, err := suggest(t, db, 10, 4); err != nil {
		t.Fatal(err)
	}
	if db.cancelled {
		t.Error("a finished read was cancelled")
	}
}

func TestSuggestionsReturnAReadError(t *testing.T) {
	boom := errors.New("boom")
	for _, reads := range [][][]string{{{"a"}}, {{"a"}, {"b"}}, {{"a", "bbbb"}}} {
		if _, err := suggest(t, &suggestionsDB{reads: reads, err: boom}, 10, 4); !errors.Is(err, boom) {
			t.Errorf("%v: error %v, want %v", reads, err, boom)
		}
	}
}
