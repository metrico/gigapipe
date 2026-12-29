package tempo

import (
	"regexp"
	"testing"

	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

var matchArg = regexp.MustCompile(`match\(val,\s*'([^']*)'\)\)?\s*(!?=)=?\s*\(?1`)

func TestIndexRegexMatchesWholeValue(t *testing.T) {
	for _, tc := range []struct {
		re, value string
		want      bool
	}{
		{"GET", "GET /api", false},
		{"GET", "GET", true},
		{"GET.*", "GET /api", true},
		{"a|b", "ab", false},
		{"a.*", "a\nb", true},
	} {
		for _, op := range []string{"=~", "!~"} {
			got, err := opRegistry[op](tc.re).String(&sql.Ctx{})
			if err != nil {
				t.Fatal(err)
			}
			m := matchArg.FindStringSubmatch(got)
			if m == nil {
				t.Fatalf("no match() in %s", got)
			}
			res := regexp.MustCompile(m[1]).MatchString(tc.value) != (m[2] == "!=")
			if want := tc.want != (op == "!~"); res != want {
				t.Errorf("%s %q against %q: %s, want %v", op, tc.re, tc.value, got, want)
			}
		}
	}
}

func TestIndexRegexRejectsInvalidPattern(t *testing.T) {
	if _, err := opRegistry["=~"]("a)|(.*").String(&sql.Ctx{}); err == nil {
		t.Fatal("want error for invalid regex")
	}
}
