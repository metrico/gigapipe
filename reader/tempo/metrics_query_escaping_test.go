package tempo

import (
	"strings"
	"testing"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// By() labels reach ClickHouse inside string literals. A backslash must not
// change where the literal ends, or the label becomes part of the query text.

func TestByLabelIsEscaped(t *testing.T) {
	window := sql.Eq(sql.NewRawObject("1"), sql.NewRawObject("1"))
	with, _ := buildByPivotCTE([]string{`span.a\'b`}, window, "attrs")
	got := render(t, with.GetQuery())
	if want := `anyIf(val, key = 'a\\\'b')`; !strings.Contains(got, want) {
		t.Fatalf("want %s in:\n%s", want, got)
	}
}

// A by attribute is pivoted on its storage key, without its scope, and its
// label is written as a query writes it.
func TestByAttributeReadsItsStorageKey(t *testing.T) {
	spans := sql.NewWith(sql.NewSelect().Select(sql.NewRawObject("trace_id")).From(sql.NewRawObject("s")), "metrics_spans")
	for label, key := range map[string]string{
		".foo": "foo", "span.foo": "foo", "resource.foo": "foo", ".5xx": "5xx", ".span.foo": "span.foo",
	} {
		t.Run(label, func(t *testing.T) {
			r := &MetricsRequest{Spans: spans, Fn: "rate", By: []string{label},
				FromNS: 10e9, ToNS: 20e9, StepNS: 1e9, AttrsTable: "attrs"}
			q, labels, err := BuildMetricsRangeQuery(r)
			if err != nil {
				t.Fatal(err)
			}
			if want := traceql_ir.QueryName(label); labels[0] != want {
				t.Errorf("label %s, want %s", labels[0], want)
			}
			res := render(t, q)
			if want := "anyIf(val, key = '" + key + "')"; !strings.Contains(res, want) {
				t.Errorf("want %s in:\n%s", want, res)
			}
			if want := "key IN ('" + key + "')"; !strings.Contains(res, want) {
				t.Errorf("want %s in:\n%s", want, res)
			}
		})
	}
}

// Series labels are written as a query writes the name, quoted where a bare
// name can't be written; the pivot reads the plain key.
func TestByLabelsAreWrittenAsInAQuery(t *testing.T) {
	spans := sql.NewWith(sql.NewSelect().Select(sql.NewRawObject("trace_id")).From(sql.NewRawObject("s")), "metrics_spans")
	r := &MetricsRequest{Spans: spans, Fn: "rate", By: []string{"span.http status", ".5xx", `.a"b`},
		FromNS: 10e9, ToNS: 20e9, StepNS: 1e9, AttrsTable: "attrs"}
	for _, build := range []func(*MetricsRequest) (sql.ISelect, []string, error){
		BuildMetricsRangeQuery, BuildMetricsInstantQuery, BuildGenericExemplarsQuery} {
		q, labels, err := build(r)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(labels, ","); got != `span."http status",."5xx",."a\"b"` {
			t.Errorf("labels %s", got)
		}
		if res := render(t, q); !strings.Contains(res, `key IN ('http status','5xx','a"b')`) {
			t.Errorf("pivot keys in:\n%s", res)
		}
	}
}

func render(t *testing.T, q sql.ISelect) string {
	t.Helper()
	res, err := q.String(sql.DefaultCtx())
	if err != nil {
		t.Fatal(err)
	}
	return res
}
