package clickhouse_transpiler

import (
	"regexp"
	"strings"
	"testing"

	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

var matchArg = regexp.MustCompile(`(NOT )?match\([^,]+,\s*'([^']*)'\)\)?(?:\s*(!?==?)\s*\(?([01]))?`)

// regexMatchCases give whether the pattern matches the value; !~ negates it.
var regexMatchCases = []struct {
	re, value string
	want      bool
}{
	{"GET", "GET /api", false},
	{"GET", "GET", true},
	{"GET.*", "GET /api", true},
	{"a|b", "ab", false},
	{"a.*", "a\nb", true},
}

// sqlRegexMatches evaluates a rendered match() condition against value,
// including a NOT prefix or a comparison with 0 or 1.
func sqlRegexMatches(t *testing.T, rendered, value string) bool {
	t.Helper()
	m := matchArg.FindStringSubmatch(rendered)
	if m == nil {
		t.Fatalf("no match() in %s", rendered)
	}
	res := regexp.MustCompile(m[2]).MatchString(value)
	if m[1] != "" {
		res = !res
	}
	if m[3] != "" && strings.HasPrefix(m[3], "!") == (m[4] == "1") {
		res = !res
	}
	return res
}

func TestMatchReMatchesWholeValue(t *testing.T) {
	for _, op := range []string{"=~", "!~"} {
		for _, tc := range regexMatchCases {
			cond, err := (&AttrConditionPlanner{}).getTermStr(&attrComparison{
				Op:    op,
				Value: traceql_ir.Static{Kind: traceql_ir.ValueString, Text: `"` + tc.re + `"`},
			}, "a")
			if err != nil {
				t.Fatal(err)
			}
			got, err := cond.String(&sql.Ctx{})
			if err != nil {
				t.Fatal(err)
			}
			if want := tc.want != (op == "!~"); sqlRegexMatches(t, got, tc.value) != want {
				t.Errorf("%s %q against %q: %s, want %v", op, tc.re, tc.value, got, want)
			}
		}
	}
}

func TestFieldRegexMatchesWholeValue(t *testing.T) {
	c := &fieldSQL{attr: func(key string) string { return key }, duration: "duration"}
	for _, op := range []string{"=~", "!~"} {
		for _, tc := range regexMatchCases {
			e := selectorFilter(t, `{.a `+op+` "`+tc.re+`"}`).(*traceql_ir.BinaryOp)
			got, err := c.regex(e)
			if err != nil {
				t.Fatal(err)
			}
			if want := tc.want != (op == "!~"); sqlRegexMatches(t, got, tc.value) != want {
				t.Errorf("%s %q against %q: %s, want %v", op, tc.re, tc.value, got, want)
			}
		}
	}
}
