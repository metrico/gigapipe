package clickhouse_planner

import (
	"testing"

	log_parser "github.com/metrico/qryn/v5/reader/logql/logql_parser"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

func TestRegexLineFilterCondition(t *testing.T) {
	cases := []struct {
		name, fn, pattern, want string
	}{
		{"positive regex", "|~", `"HTTP 4[0-9][0-9]"`, "(match(string, 'HTTP 4[0-9][0-9]')) == (1)"},
		{"negative regex", "!~", `"HTTP 4[0-9][0-9]"`, "(match(string, 'HTTP 4[0-9][0-9]')) == (0)"},
		{"negative case-insensitive regex", "!~", `"(?i)http 4[0-9][0-9]"`, "(match(string, '(?i)http 4[0-9][0-9]')) == (0)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := &LineFilterPlanner{}
			cond, err := p.buildSimpleCondition(c.fn, &log_parser.LineFilterSimple{
				Val: log_parser.QuotedString{Str: c.pattern},
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := cond.String(&sql.Ctx{Params: map[string]sql.SQLObject{}, Result: map[string]sql.SQLObject{}})
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("got %s, want %s", got, c.want)
			}
		})
	}
}
