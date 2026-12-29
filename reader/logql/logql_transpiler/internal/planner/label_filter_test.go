package planner

import (
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_parser"
)

func TestLabelFilterRegexMatchesWholeValue(t *testing.T) {
	cases := []struct {
		op, pattern, value string
		want               bool
	}{
		{"=~", "err", "error", false},
		{"!~", "err", "error", true},
		{"=~", "err", "err", true},
		{"!~", "err", "err", false},
		{"=~", "a.*", "a\nb", true},
	}
	for _, c := range cases {
		filter := &logql_parser.LabelFilter{Head: logql_parser.Head{SimpleHead: &logql_parser.SimpleLabelFilter{
			Label:  logql_parser.LabelName{Name: "level"},
			Fn:     c.op,
			StrVal: &logql_parser.QuotedString{Str: `"` + c.pattern + `"`},
		}}}
		fn, err := (&LabelFilterPlanner{}).makeFilter(filter)
		if err != nil {
			t.Fatal(err)
		}
		if got := fn(map[string]string{"level": c.value}); got != c.want {
			t.Errorf("level%s%q on %q: got %v, want %v", c.op, c.pattern, c.value, got, c.want)
		}
	}
}
