package promql_transpiler

import (
	"regexp"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
	"github.com/prometheus/prometheus/model/labels"
)

var matchCall = regexp.MustCompile(`match\([^,]+, '([^']*)'\)\)? == \(?([01])\)?`)

func TestStreamSelectRegexMatchesWholeValue(t *testing.T) {
	cases := []struct {
		typ            labels.MatchType
		pattern, value string
		want           bool
	}{
		{labels.MatchRegexp, "ad", "load-generator", false},
		{labels.MatchNotRegexp, "ad", "load-generator", true},
		{labels.MatchRegexp, "ad", "ad", true},
		{labels.MatchNotRegexp, "ad", "ad", false},
		{labels.MatchRegexp, "a.*", "a\nb", true},
	}
	for _, c := range cases {
		matcher := labels.MustNewMatcher(c.typ, "job", c.pattern)
		req, err := streamSelect(matcher).Process(&shared.PlannerContext{})
		if err != nil {
			t.Fatal(err)
		}
		rendered, err := req.String(sql.DefaultCtx())
		if err != nil {
			t.Fatal(err)
		}
		m := matchCall.FindStringSubmatch(rendered)
		if m == nil {
			t.Fatalf("no match() call in %s", rendered)
		}
		if got := regexp.MustCompile(m[1]).MatchString(c.value) == (m[2] == "1"); got != c.want {
			t.Errorf("%s on %q: got %v, want %v\n%s", matcher, c.value, got, c.want, rendered)
		}
	}
}
