package clickhouse_planner

import (
	"regexp/syntax"
	"slices"
	"strings"
	"testing"

	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

func TestParseRegexpPattern(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		wantPattern string
		wantNames   []string
	}{
		{
			name:        "python named group",
			input:       `v=(?P<v>[0-9]+)`,
			wantPattern: `v=([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "perl named group",
			input:       `v=(?<v>[0-9]+)`,
			wantPattern: `v=([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "mixed python and perl named groups",
			input:       `a=(?P<a>\w+)\s+b=(?<b>[0-9]+)`,
			wantPattern: `a=(\w+)\s+b=([0-9]+)`,
			wantNames:   []string{"a", "b"},
		},
		{
			name:        "unnamed and named groups",
			input:       `(\w+)=(?<v>[0-9]+)(?P<unit>ms|s)`,
			wantPattern: `(\w+)=([0-9]+)(ms|s)`,
			wantNames:   []string{"", "v", "unit"},
		},
		{
			name:        "nested named and unnamed groups",
			input:       `(?<a>foo((?<b>bar))(?P<c>baz))`,
			wantPattern: `(foo((bar))(baz))`,
			wantNames:   []string{"a", "", "b", "c"},
		},
		{
			name:        "non-capturing group does not add empty label",
			input:       `(?:foo|bar)\s+v=(?<v>[0-9]+)`,
			wantPattern: `(?:foo|bar)\s+v=([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "inline and scoped flags do not add empty labels",
			input:       `(?i)prefix=(?m:abc)\s+v=(?<v>[a-z]+)`,
			wantPattern: `(?i)prefix=(?m:abc)\s+v=([a-z]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "escaped parens are untouched",
			input:       `\(?<not_a_group>\)\s+\\(?<v>[0-9]+)`,
			wantPattern: `\(?<not_a_group>\)\s+\\([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "character class containing named group syntax",
			input:       `[(?<x>)](?<v>[0-9]+)`,
			wantPattern: `[(?<x>)]([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "character class with leading closing bracket",
			input:       `[][(?<x>)]+[^](?<y>)](?<v>[0-9]+)`,
			wantPattern: `[][(?<x>)]+[^](?<y>)]([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "character class with escaped closing bracket",
			input:       `[\](?<x>)](?<v>[0-9]+)`,
			wantPattern: `[\](?<x>)]([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "character class with posix classes",
			input:       `[[:digit:][:^alpha:](?<x>)](?<v>[0-9]+)`,
			wantPattern: `[[:digit:][:^alpha:](?<x>)]([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "quoted literal Q..E containing named group syntax",
			input:       `\Q(?<x>)\E(?<v>[0-9]+)`,
			wantPattern: `\Q(?<x>)\E([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "escaped backslash before Q is not a literal quote",
			input:       `\\Q(?<v>[0-9]+)`,
			wantPattern: `\\Q([0-9]+)`,
			wantNames:   []string{"v"},
		},
		{
			name:        "empty named and unnamed groups",
			input:       `(?<empty>)()`,
			wantPattern: `()()`,
			wantNames:   []string{"empty", ""},
		},
		{
			name:        "no capturing groups",
			input:       `foo=bar`,
			wantPattern: `foo=bar`,
			wantNames:   []string{},
		},
		{
			name:        "empty pattern",
			input:       ``,
			wantPattern: ``,
			wantNames:   []string{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotPattern, gotNames, err := parseRegexpPattern(tc.input)
			if err != nil {
				t.Fatalf("parseRegexpPattern(%q) unexpected error: %v", tc.input, err)
			}
			if gotPattern != tc.wantPattern {
				t.Errorf("pattern = %q, want %q", gotPattern, tc.wantPattern)
			}
			if !slices.Equal(gotNames, tc.wantNames) {
				t.Errorf("names = %v, want %v", gotNames, tc.wantNames)
			}

			// Invariant: rewritten pattern must remain valid RE2 with the exact
			// same capture count and zero named captures left.
			reparsed, err := syntax.Parse(gotPattern, syntax.Perl)
			if err != nil {
				t.Fatalf("rewritten pattern %q failed RE2 parse: %v", gotPattern, err)
			}
			if reparsed.MaxCap() != len(gotNames) {
				t.Errorf("rewritten MaxCap() = %d, len(names) = %d", reparsed.MaxCap(), len(gotNames))
			}
			for idx, name := range reparsed.CapNames() {
				if name != "" {
					t.Errorf("rewritten pattern still has named group %q at index %d", name, idx)
				}
			}
		})
	}
}

func TestParseRegexpPatternErrors(t *testing.T) {
	invalid := []struct {
		name  string
		input string
	}{
		{name: "positive lookbehind", input: `(?<=v=)(?<v>[0-9]+)`},
		{name: "negative lookbehind", input: `(?<!v=)(?<v>[0-9]+)`},
		{name: "positive lookahead", input: `(?=v=)(?<v>[0-9]+)`},
		{name: "negative lookahead", input: `(?!v=)(?<v>[0-9]+)`},
		{name: "empty group name", input: `(?<>[0-9]+)`},
		{name: "invalid group name hyphen", input: `(?<a-b>[0-9]+)`},
		{name: "unclosed group name", input: `(?<v[0-9]+)`},
		{name: "unclosed paren", input: `v=(?<v>[0-9]+`},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := parseRegexpPattern(tc.input); err == nil {
				t.Fatalf("parseRegexpPattern(%q) succeeded, want error", tc.input)
			}
		})
	}
}

func TestRegexMapSQLIdenticalForNamedGroupForms(t *testing.T) {
	patP, namesP, err := parseRegexpPattern(`v=(?P<v>[0-9]+)`)
	if err != nil {
		t.Fatalf("parseRegexpPattern (?P<v>): %v", err)
	}
	patAngle, namesAngle, err := parseRegexpPattern(`v=(?<v>[0-9]+)`)
	if err != nil {
		t.Fatalf("parseRegexpPattern (?<v>): %v", err)
	}

	ctxP := &sql.Ctx{Params: map[string]sql.SQLObject{}, Result: map[string]sql.SQLObject{}}
	sqlP, err := (&regexMap{col: sql.NewRawObject("string"), labels: namesP, re: patP}).String(ctxP)
	if err != nil {
		t.Fatalf("regexMap.String (?P<v>): %v", err)
	}

	ctxAngle := &sql.Ctx{Params: map[string]sql.SQLObject{}, Result: map[string]sql.SQLObject{}}
	sqlAngle, err := (&regexMap{col: sql.NewRawObject("string"), labels: namesAngle, re: patAngle}).String(ctxAngle)
	if err != nil {
		t.Fatalf("regexMap.String (?<v>): %v", err)
	}

	if sqlAngle != sqlP {
		t.Fatalf("SQL mismatch:\n(?<v>):  %s\n(?P<v>): %s", sqlAngle, sqlP)
	}
	if !strings.Contains(sqlAngle, "['v'] as re_lbls_") {
		t.Errorf("expected extracted label 'v' in SQL, got %s", sqlAngle)
	}
	if !strings.Contains(sqlAngle, `extractAllGroupsHorizontal(string, 'v=([0-9]+)')`) {
		t.Errorf("expected rewritten pattern in SQL, got %s", sqlAngle)
	}
}
