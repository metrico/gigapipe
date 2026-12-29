package clickhouse_planner

import (
	"regexp"
	"testing"

	clconfig "github.com/metrico/cloki-config"
	"github.com/metrico/qryn/v5/reader/config"
	"github.com/metrico/qryn/v5/reader/logql/logql_parser"
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

var matchCall = regexp.MustCompile(`match\([^,]+, '([^']*)'\)\)? == \(?([01])\)?`)

// evalLabelMatch evaluates the first match() call in rendered SQL against value.
func evalLabelMatch(t *testing.T, rendered, value string) bool {
	t.Helper()
	m := matchCall.FindStringSubmatch(rendered)
	if m == nil {
		t.Fatalf("no match() call in %s", rendered)
	}
	return regexp.MustCompile(m[1]).MatchString(value) == (m[2] == "1")
}

var labelRegexCases = []struct {
	op, pattern, value string
	want               bool
}{
	{"=~", "ad", "load-generator", false},
	{"!~", "ad", "load-generator", true},
	{"=~", "ad", "ad", true},
	{"!~", "ad", "ad", false},
	{"=~", "a.*", "a\nb", true},
}

func TestStreamSelectRegexMatchesWholeValue(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	defer func() { config.Cloki = previous }()

	for _, c := range labelRegexCases {
		planner := &StreamSelectPlanner{LabelNames: []string{"job"}, Ops: []string{c.op}, Values: []string{c.pattern}}
		req, err := planner.Process(&shared.PlannerContext{})
		if err != nil {
			t.Fatal(err)
		}
		ctx := &sql.Ctx{Params: map[string]sql.SQLObject{}, Result: map[string]sql.SQLObject{}}
		rendered, err := req.String(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := evalLabelMatch(t, rendered, c.value); got != c.want {
			t.Errorf("job%s%q on %q: got %v, want %v\n%s", c.op, c.pattern, c.value, got, c.want, rendered)
		}
	}
}

func TestLabelFilterRegexMatchesWholeValue(t *testing.T) {
	for _, c := range labelRegexCases {
		expr := &logql_parser.SimpleLabelFilter{
			Label:  logql_parser.LabelName{Name: "level"},
			Fn:     c.op,
			StrVal: &logql_parser.QuotedString{Str: `"` + c.pattern + `"`},
		}
		cond, err := (&LabelFilterPlanner{}).makeSimpleStrSqlCond(nil, expr)
		if err != nil {
			t.Fatal(err)
		}
		ctx := &sql.Ctx{Params: map[string]sql.SQLObject{}, Result: map[string]sql.SQLObject{}}
		rendered, err := cond.String(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := evalLabelMatch(t, rendered, c.value); got != c.want {
			t.Errorf("level%s%q on %q: got %v, want %v\n%s", c.op, c.pattern, c.value, got, c.want, rendered)
		}
	}
}
