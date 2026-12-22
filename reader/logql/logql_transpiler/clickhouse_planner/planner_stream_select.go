package clickhouse_planner

import (
	"fmt"
	"github.com/metrico/qryn/v5/reader/config"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

type StreamSelectPlanner struct {
	NoStreamSelect bool
	LabelNames     []string
	Ops            []string
	Values         []string
	Offset         *time.Duration
}

func (s *StreamSelectPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	if s.NoStreamSelect {
		return nil, nil
	}
	from := ctx.From
	if s.Offset != nil {
		from = from.Add(*s.Offset)
	} else if ctx.Offset.Nanoseconds() != 0 {
		from = from.Add(ctx.Offset)
	}
	var emptyLabels []string
	if !config.Cloki.Setting.ClokiReader.OmitEmptyValues {
		// Build new slices rather than deleting while indexing into the old ones.
		var names, ops, values []string
		for i, name := range s.LabelNames {
			op, value := s.Ops[i], s.Values[i]
			if (op == "=" || op == "=~") && value == "" {
				emptyLabels = append(emptyLabels, name)
				continue
			}
			if op == "=~" && value == ".*" {
				continue
			}
			names = append(names, name)
			ops = append(ops, op)
			values = append(values, value)
		}
		slices.Reverse(emptyLabels)
		s.LabelNames, s.Ops, s.Values = names, ops, values
	}
	// A stream without a label reads as having it with the empty value, so a
	// matcher that accepts "" also keeps streams that lack the label. Such a
	// matcher becomes an exclusion clause (the label is present with a value
	// the matcher rejects) whose bit must stay unset; every other matcher is a
	// required clause whose bit must be set. At least one required clause is
	// needed to find the candidate streams, so when every matcher accepts ""
	// all of them stay required. ADVANCED_OMIT_EMPTY_VALUES keeps every matcher
	// required.
	acceptsEmpty := make([]bool, len(s.LabelNames))
	absentAsEmpty := false
	for i := range s.LabelNames {
		acceptsEmpty[i] = matcherAcceptsEmpty(s.Ops[i], s.Values[i])
		if !acceptsEmpty[i] {
			absentAsEmpty = !config.Cloki.Setting.ClokiReader.OmitEmptyValues
		}
	}
	if len(s.LabelNames) > MaxBitSetClauses {
		return nil, &shared.NotSupportedError{
			Msg: fmt.Sprintf("at most %d label matchers are supported", MaxBitSetClauses),
		}
	}
	clauses := make([]sql.SQLCondition, len(s.LabelNames))
	var requiredBits uint64
	for i, name := range s.LabelNames {
		op := s.Ops[i]
		if absentAsEmpty && acceptsEmpty[i] {
			op = negatedMatcherOps[op]
		} else {
			requiredBits |= 1 << uint(i)
		}
		var valClause sql.SQLCondition
		switch op {
		case "=":
			valClause = sql.Eq(sql.NewRawObject("val"), sql.NewStringVal(s.Values[i]))
		case "!=":
			valClause = sql.Neq(sql.NewRawObject("val"), sql.NewStringVal(s.Values[i]))
		case "=~":
			valClause = sql.Eq(&SqlMatch{
				col: sql.NewRawObject("val"), pattern: anchorLabelRegex(s.Values[i])}, sql.NewIntVal(1))
		case "!~":
			valClause = sql.Eq(&SqlMatch{
				col: sql.NewRawObject("val"), pattern: anchorLabelRegex(s.Values[i])}, sql.NewIntVal(0))
		default:
			return nil, &shared.NotSupportedError{
				Msg: fmt.Sprintf("%s op not supported", s.Ops[i]),
			}
		}
		clauses[i] = sql.And(
			sql.Eq(sql.NewRawObject("key"), sql.NewStringVal(name)),
			valClause)
	}

	fpRequest := sql.NewSelect().
		Select(sql.NewRawObject("fingerprint")).
		From(sql.NewRawObject(ctx.TimeSeriesGinTableName)).
		AndWhere(
			sql.Ge(sql.NewRawObject("date"), sql.NewStringVal(FormatFromDate(from))),
			GetTypes(ctx),
			sql.Or(clauses...)).
		GroupBy(sql.NewRawObject("fingerprint")).
		AndHaving(sql.Eq(&SqlBitSetAnd{clauses}, NewBitMask(requiredBits)))
	return s.processEmptyLabels(ctx, fpRequest, emptyLabels)
}

// negatedMatcherOps maps each label matcher operator to its negation.
var negatedMatcherOps = map[string]string{"=": "!=", "!=": "=", "=~": "!~", "!~": "=~"}

// anchorLabelRegex anchors a label matcher regex so it must match the whole
// value, not a substring of it, with . matching newlines too.
func anchorLabelRegex(re string) string {
	return "^(?s:" + re + ")$"
}

// matcherAcceptsEmpty reports whether a label matcher matches the empty value.
// A regex that does not compile reports false.
func matcherAcceptsEmpty(op, value string) bool {
	switch op {
	case "=":
		return value == ""
	case "!=":
		return value != ""
	case "=~", "!~":
		re, err := regexp.Compile(anchorLabelRegex(value))
		if err != nil {
			return false
		}
		return re.MatchString("") == (op == "=~")
	}
	return false
}

func (s *StreamSelectPlanner) processEmptyLabels(ctx *shared.PlannerContext,
	req sql.ISelect, emptyLabels []string) (sql.ISelect, error) {
	if len(emptyLabels) == 0 {
		return req, nil
	}
	var withFpPreRequest *sql.With
	if len(s.LabelNames) > 0 {
		withFpPreRequest = sql.NewWith(req, "fp_pre_req")
	}
	var emptyClauses []sql.SQLCondition
	for _, label := range emptyLabels {
		_l := label
		c := sql.Eq(sql.NewCustomCol(func(ctx *sql.Ctx, options ...int) (string, error) {
			strL, err := sql.NewStringVal(_l).String(ctx, options...)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("simpleJSONHas(labels, %s)", strL), nil
		}), sql.NewIntVal(0))
		emptyClauses = append(emptyClauses, c)
	}
	res := sql.NewSelect().
		Select(sql.NewSimpleCol("fingerprint", "fingerprint")).
		From(sql.NewRawObject(ctx.TimeSeriesTableName)).
		AndWhere(
			sql.Ge(sql.NewRawObject("date"), sql.NewStringVal(FormatFromDate(ctx.From))),
			sql.And(emptyClauses...))
	if len(s.LabelNames) > 0 {
		res = res.
			With(withFpPreRequest).
			AndWhere(sql.NewIn(sql.NewRawObject("fingerprint"), sql.NewWithRef(withFpPreRequest)))
	}
	return res, nil
}

// MaxBitSetClauses is the most clauses SqlBitSetAnd can hold: one bit each in
// a UInt64.
const MaxBitSetClauses = 64

// NewBitMask renders mask as a UInt64 literal to compare SqlBitSetAnd with.
func NewBitMask(mask uint64) sql.SQLObject {
	return sql.NewRawObject(strconv.FormatUint(mask, 10))
}

// AllBitsMask is the mask with the low n bits set, for n up to
// MaxBitSetClauses.
func AllBitsMask(n int) uint64 {
	if n >= MaxBitSetClauses {
		return ^uint64(0)
	}
	return 1<<uint(n) - 1
}

// SqlBitSetAnd ORs, over a group, a bit set with bit i set where clause i
// holds. Clauses past the eighth are widened to UInt64 so their bits survive.
type SqlBitSetAnd struct {
	clauses []sql.SQLCondition
}

func NewSqlBitSetAnd(clauses []sql.SQLCondition) *SqlBitSetAnd {
	return &SqlBitSetAnd{clauses: clauses}
}

func (s *SqlBitSetAnd) String(ctx *sql.Ctx, options ...int) (string, error) {
	strConditions := make([]string, len(s.clauses))
	for i, c := range s.clauses {
		var err error
		strConditions[i], err = c.String(ctx, options...)
		if err != nil {
			return "", err
		}
		// A condition is a UInt8, which loses bits shifted past the eighth.
		if i >= 8 {
			strConditions[i] = fmt.Sprintf("toUInt64(%s)", strConditions[i])
		}
		strConditions[i] = fmt.Sprintf("bitShiftLeft(%s, %d)", strConditions[i], i)
	}
	return fmt.Sprintf("groupBitOr(%s)", strings.Join(strConditions, " + ")), nil
}
