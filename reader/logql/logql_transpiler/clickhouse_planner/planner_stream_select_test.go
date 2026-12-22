package clickhouse_planner

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	clconfig "github.com/metrico/cloki-config"
	"github.com/metrico/qryn/v5/reader/config"
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/utils/regexmatch"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStreamSelectPlannerRemovesEmptyAndMatchAllMatchers(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	defer func() { config.Cloki = previous }()

	tests := []struct {
		name   string
		names  []string
		ops    []string
		values []string
		want   []string
	}{
		{"empty equals last", []string{"job", "env"}, []string{"=", "="}, []string{"x", ""}, []string{"job"}},
		{"empty regex last", []string{"job", "env"}, []string{"=", "=~"}, []string{"x", ""}, []string{"job"}},
		{"empty before match all", []string{"job", "env", "pod"}, []string{"=", "=", "=~"}, []string{"x", "", ".*"}, []string{"job"}},
		{"empty first", []string{"env", "job"}, []string{"=", "="}, []string{"", "x"}, []string{"job"}},
		{"match all last", []string{"job", "pod"}, []string{"=", "=~"}, []string{"x", ".*"}, []string{"job"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			planner := &StreamSelectPlanner{LabelNames: tt.names, Ops: tt.ops, Values: tt.values}

			_, err := planner.Process(&shared.PlannerContext{})

			require.NoError(t, err)
			assert.Equal(t, tt.want, planner.LabelNames)
			assert.Len(t, planner.Ops, len(tt.want))
			assert.Len(t, planner.Values, len(tt.want))
		})
	}
}

func TestMatcherAcceptsEmpty(t *testing.T) {
	tests := []struct {
		op, value string
		want      bool
	}{
		{"=", "", true},
		{"=", "v", false},
		{"!=", "v", true},
		{"!=", "", false},
		{"=~", "", true},
		{"=~", "|v", true},
		{"=~", "(v)?", true},
		{"=~", ".*", true},
		{"=~", "v", false},
		{"=~", ".+", false},
		{"!~", "v", true},
		{"!~", "v.*", true},
		{"!~", "", false},
		{"!~", "|v", false},
		{"=~", "(", false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, matcherAcceptsEmpty(tt.op, tt.value), "%s%q", tt.op, tt.value)
	}
}

func renderStreamSelect(t *testing.T, names, ops, values []string) string {
	t.Helper()
	planner := &StreamSelectPlanner{LabelNames: names, Ops: ops, Values: values}
	req, err := planner.Process(&shared.PlannerContext{TimeSeriesGinTableName: "time_series_gin"})
	require.NoError(t, err)
	str, err := req.String(&sql.Ctx{Params: map[string]sql.SQLObject{}, Result: map[string]sql.SQLObject{}})
	require.NoError(t, err)
	return str
}

func TestStreamSelectPlannerAnchorsRegexes(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	defer func() { config.Cloki = previous }()

	got := renderStreamSelect(t, []string{"job", "env"}, []string{"=~", "!~"}, []string{"x|y", "prod"})
	assert.Contains(t, got, `match(val, '(?s)^(?:x|y)$')`)
	assert.Contains(t, got, `match(val, '(?s)^(?:prod)$')`)
	assert.NotContains(t, got, `match(val, 'x|y')`)
}

// A matcher that accepts the empty value turns into an exclusion clause: its
// bit must stay unset, so only the bits of required matchers form the HAVING
// constant.
func TestStreamSelectPlannerKeepsStreamsWithoutLabel(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	defer func() { config.Cloki = previous }()

	tests := []struct {
		name       string
		op, value  string
		clause     string
		havingBits string
	}{
		{"not equal", "!=", "prod", `((key) == ('env')) and ((val) == ('prod'))`, "== (1))"},
		{"not regex", "!~", "prod", `((key) == ('env')) and ((match(val, '(?s)^(?:prod)$')) == (1))`, "== (1))"},
		{"optional regex", "=~", "|prod", `((key) == ('env')) and ((match(val, '(?s)^(?:|prod)$')) == (0))`, "== (1))"},
		{"required regex", "=~", "prod|production", `((key) == ('env')) and ((match(val, '(?s)^(?:prod|production)$')) == (1))`, "== (3))"},
		{"required not equal empty", "!=", "", `((key) == ('env')) and ((val) != (''))`, "== (3))"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := renderStreamSelect(t, []string{"job", "env"}, []string{"=", tt.op}, []string{"x", tt.value})
			assert.Contains(t, got, tt.clause)
			assert.True(t, strings.HasSuffix(strings.TrimSpace(got), tt.havingBits), got)
		})
	}
}

// When every matcher accepts the empty value there is no required clause to
// find candidate streams, so all of them stay required.
func TestStreamSelectPlannerAllMatchersAcceptEmpty(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	defer func() { config.Cloki = previous }()

	got := renderStreamSelect(t, []string{"env"}, []string{"!="}, []string{"prod"})
	assert.Contains(t, got, `((key) == ('env')) and ((val) != ('prod'))`)
	assert.True(t, strings.HasSuffix(strings.TrimSpace(got), "== (1))"), got)
}

// ADVANCED_OMIT_EMPTY_VALUES keeps every matcher required.
func TestStreamSelectPlannerOmitEmptyValuesKeepsMatchersRequired(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	config.Cloki.Setting.ClokiReader.OmitEmptyValues = true
	defer func() { config.Cloki = previous }()

	got := renderStreamSelect(t, []string{"job", "env"}, []string{"=", "!="}, []string{"x", "prod"})
	assert.Contains(t, got, `((key) == ('env')) and ((val) != ('prod'))`)
	assert.True(t, strings.HasSuffix(strings.TrimSpace(got), "== (3))"), got)
}

// Label regexes let . match newlines, in the SQL and in the Go check alike.
func TestStreamSelectPlannerRegexDotMatchesNewline(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	defer func() { config.Cloki = previous }()

	got := renderStreamSelect(t, []string{"job", "note"}, []string{"=", "=~"}, []string{"x", "a.b"})
	assert.Contains(t, got, `match(val, '(?s)^(?:a.b)$')`)
	assert.True(t, regexp.MustCompile(regexmatch.AnchorLabelRegex("a.b")).MatchString("a\nb"))
	assert.True(t, regexp.MustCompile(regexmatch.AnchorLabelRegex(".*")).MatchString("a\nb"))
	assert.False(t, regexp.MustCompile(regexmatch.AnchorLabelRegex("a.b")).MatchString("a\n\nb"))
}

// Bits past the eighth must survive: every clause is widened to UInt64 before
// it is shifted, and the mask is a UInt64 literal.
func TestStreamSelectPlannerManyMatchers(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	defer func() { config.Cloki = previous }()

	var names, ops, values []string
	for i := 0; i < 9; i++ {
		names = append(names, fmt.Sprintf("l%d", i))
		ops = append(ops, "=")
		values = append(values, "v")
	}
	names, ops, values = append(names, "env"), append(ops, "!="), append(values, "prod")

	got := renderStreamSelect(t, names, ops, values)
	assert.Contains(t, got, `bitShiftLeft(toUInt64(((key) == ('l8')) and ((val) == ('v'))), 8)`)
	assert.Contains(t, got, `bitShiftLeft(toUInt64(((key) == ('env')) and ((val) == ('prod'))), 9)`)
	assert.True(t, strings.HasSuffix(strings.TrimSpace(got), "== (511))"), got)
}

func TestStreamSelectPlannerMatcherLimit(t *testing.T) {
	previous := config.Cloki
	config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	defer func() { config.Cloki = previous }()

	build := func(n int) ([]string, []string, []string) {
		var names, ops, values []string
		for i := 0; i < n; i++ {
			names = append(names, fmt.Sprintf("l%d", i))
			ops = append(ops, "=")
			values = append(values, "v")
		}
		return names, ops, values
	}
	names, ops, values := build(MaxBitSetClauses)
	got := renderStreamSelect(t, names, ops, values)
	assert.True(t, strings.HasSuffix(strings.TrimSpace(got), "== (18446744073709551615))"), got)

	names, ops, values = build(MaxBitSetClauses + 1)
	planner := &StreamSelectPlanner{LabelNames: names, Ops: ops, Values: values}
	_, err := planner.Process(&shared.PlannerContext{TimeSeriesGinTableName: "time_series_gin"})
	var notSupported *shared.NotSupportedError
	assert.ErrorAs(t, err, &notSupported)
}

func TestAllBitsMask(t *testing.T) {
	assert.Equal(t, uint64(0), AllBitsMask(0))
	assert.Equal(t, uint64(511), AllBitsMask(9))
	assert.Equal(t, uint64(1<<63-1), AllBitsMask(63))
	assert.Equal(t, ^uint64(0), AllBitsMask(64))
}
