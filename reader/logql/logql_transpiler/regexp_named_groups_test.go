package logql_transpiler

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRegexpNamedGroupFormsProduceIdenticalSQL(t *testing.T) {
	req := rangeReq(gridD0.Add(2*time.Hour), gridD0.Add(3*time.Hour), 5*time.Minute)

	cases := []struct {
		name      string
		queryP    string
		queryPerl string
		wantLbls  string
		wantRe    string
	}{
		{
			name:      "log stream selector",
			queryP:    `{app="issue_re"} | regexp "v=(?P<v>[0-9]+)"`,
			queryPerl: `{app="issue_re"} | regexp "v=(?<v>[0-9]+)"`,
			wantLbls:  `['v'] as re_lbls_`,
			wantRe:    `extractAllGroupsHorizontal(string, 'v=([0-9]+)')`,
		},
		{
			name:      "sum by extracted label over count_over_time",
			queryP:    `sum by (v) (count_over_time({app="issue_re"} | regexp "v=(?P<v>[0-9]+)" [5m]))`,
			queryPerl: `sum by (v) (count_over_time({app="issue_re"} | regexp "v=(?<v>[0-9]+)" [5m]))`,
			wantLbls:  `['v'] as re_lbls_`,
			wantRe:    `extractAllGroupsHorizontal(string, 'v=([0-9]+)')`,
		},
		{
			name:      "mixed (?P<name>) and (?<name>) groups",
			queryP:    `{app="issue_re"} | regexp "a=(?P<a>[a-z]+) b=(?P<b>[0-9]+)"`,
			queryPerl: `{app="issue_re"} | regexp "a=(?P<a>[a-z]+) b=(?<b>[0-9]+)"`,
			wantLbls:  `['a','b'] as re_lbls_`,
			wantRe:    `extractAllGroupsHorizontal(string, 'a=([a-z]+) b=([0-9]+)')`,
		},
		{
			name:      "regexp before Go-side logfmt stage",
			queryP:    `{app="issue_re"} | regexp "v=(?P<v>[0-9]+)" | logfmt`,
			queryPerl: `{app="issue_re"} | regexp "v=(?<v>[0-9]+)" | logfmt`,
			wantLbls:  `['v'] as re_lbls_`,
			wantRe:    `extractAllGroupsHorizontal(string, 'v=([0-9]+)')`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			planP := runRequest(t, tc.queryP, req, nil)
			planPerl := runRequest(t, tc.queryPerl, req, nil)

			if !slices.Equal(planPerl.sql, planP.sql) {
				t.Fatalf("SQL differs between (?P<...>) and (?<...>):\n(?<...>):  %v\n(?P<...>): %v", planPerl.sql, planP.sql)
			}
			if len(planPerl.sql) == 0 {
				t.Fatal("expected at least one SQL statement")
			}
			joined := strings.Join(planPerl.sql, "\n")
			if !strings.Contains(joined, tc.wantLbls) {
				t.Errorf("expected %q in SQL:\n%s", tc.wantLbls, joined)
			}
			if !strings.Contains(joined, tc.wantRe) {
				t.Errorf("expected %q in SQL:\n%s", tc.wantRe, joined)
			}
		})
	}
}
