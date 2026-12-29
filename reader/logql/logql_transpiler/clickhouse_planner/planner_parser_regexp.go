package clickhouse_planner

import (
	"fmt"
	"regexp/syntax"
	"strings"
	"unicode/utf8"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

func (p *ParserPlanner) regexp(ctx *shared.PlannerContext) (sql.ISelect, error) {
	req, err := p.Main.Process(ctx)
	if err != nil {
		return nil, err
	}

	if len(p.Vals) == 0 {
		return nil, fmt.Errorf("regexp parser requires a pattern")
	}

	pattern, names, err := parseRegexpPattern(p.Vals[0])
	if err != nil {
		return nil, err
	}

	sel, err := patchCol(req.GetSelect(), "labels", func(object sql.SQLObject) (sql.SQLObject, error) {
		return &sqlMapUpdate{
			m1: object,
			m2: &regexMap{
				col:    sql.NewRawObject("string"),
				labels: names,
				re:     pattern,
			},
		}, nil
	})
	if err != nil {
		return nil, err
	}

	return req.Select(sel...), nil
}

// parseRegexpPattern validates a LogQL RE2 regexp pattern, extracts the name of
// each capturing group in capture order (empty string for unnamed groups), and
// rewrites named capturing groups (?P<name>...) and (?<name>...) into plain
// capturing groups (...) for ClickHouse's extractAllGroupsHorizontal.
func parseRegexpPattern(re string) (string, []string, error) {
	parsed, err := syntax.Parse(re, syntax.Perl)
	if err != nil {
		return "", nil, err
	}
	names := parsed.CapNames()[1:]
	return stripCaptureGroupNames(re), names, nil
}

// stripCaptureGroupNames rewrites (?P<name>...) and (?<name>...) in a validated
// Perl-mode RE2 pattern into plain capturing groups (...), leaving escapes,
// \Q...\E literal quotes, and character classes untouched.
func stripCaptureGroupNames(re string) string {
	var b strings.Builder
	b.Grow(len(re))

	inClass := false
	classStart := false

	for i := 0; i < len(re); {
		if inClass {
			switch re[i] {
			case '\\':
				if i+1 < len(re) {
					_, size := utf8.DecodeRuneInString(re[i+1:])
					b.WriteString(re[i : i+1+size])
					i += 1 + size
				} else {
					b.WriteByte(re[i])
					i++
				}
				classStart = false
			case '[':
				// POSIX character classes like [:digit:] or [:^alpha:] contain a ']'
				// that does not close the outer character class.
				if end := matchPOSIXClassEnd(re, i); end > i {
					b.WriteString(re[i:end])
					i = end
					classStart = false
					continue
				}
				b.WriteByte(re[i])
				i++
				classStart = false
			case ']':
				b.WriteByte(re[i])
				i++
				if classStart {
					classStart = false
				} else {
					inClass = false
				}
			default:
				b.WriteByte(re[i])
				i++
				classStart = false
			}
			continue
		}

		switch re[i] {
		case '\\':
			if i+1 < len(re) && re[i+1] == 'Q' {
				end := strings.Index(re[i+2:], `\E`)
				if end < 0 {
					b.WriteString(re[i:])
					return b.String()
				}
				b.WriteString(re[i : i+2+end+2])
				i += 2 + end + 2
				continue
			}
			if i+1 < len(re) {
				_, size := utf8.DecodeRuneInString(re[i+1:])
				b.WriteString(re[i : i+1+size])
				i += 1 + size
			} else {
				b.WriteByte(re[i])
				i++
			}
		case '[':
			inClass = true
			classStart = true
			b.WriteByte(re[i])
			i++
			if i < len(re) && re[i] == '^' {
				b.WriteByte(re[i])
				i++
			}
		case '(':
			if strings.HasPrefix(re[i:], "(?P<") || strings.HasPrefix(re[i:], "(?<") {
				if gt := strings.IndexByte(re[i:], '>'); gt > 0 {
					b.WriteByte('(')
					i += gt + 1
					continue
				}
			}
			b.WriteByte(re[i])
			i++
		default:
			b.WriteByte(re[i])
			i++
		}
	}
	return b.String()
}

// matchPOSIXClassEnd returns the index immediately after a POSIX character
// class (such as [:digit:] or [:^alnum:]) starting at re[i], or i if re[i:]
// does not start one.
func matchPOSIXClassEnd(re string, i int) int {
	if i+2 >= len(re) || re[i] != '[' || re[i+1] != ':' {
		return i
	}
	j := i + 2
	if j < len(re) && re[j] == '^' {
		j++
	}
	start := j
	for j < len(re) && re[j] >= 'a' && re[j] <= 'z' {
		j++
	}
	if j > start && j+1 < len(re) && re[j] == ':' && re[j+1] == ']' {
		return j + 2
	}
	return i
}

type regexMap struct {
	col    sql.SQLObject
	labels []string
	re     string
}

func (r *regexMap) String(ctx *sql.Ctx, opts ...int) (string, error) {
	strCol, err := r.col.String(ctx, opts...)
	if err != nil {
		return "", err
	}

	strLabels := make([]string, len(r.labels))
	for i, l := range r.labels {
		var err error
		strLabels[i], err = (sql.NewStringVal(l)).String(ctx, opts...)
		if err != nil {
			return "", err
		}
	}

	strRe, err := (sql.NewStringVal(r.re)).String(ctx, opts...)
	if err != nil {
		return "", err
	}

	id := ctx.Id()

	return fmt.Sprintf("mapFromArrays("+
		"arrayFilter("+
		" (x,y) -> x != '' AND y != '',"+
		"  [%[1]s] as re_lbls_%[2]d,"+
		"  arrayMap(x -> x[length(x)], extractAllGroupsHorizontal(%[4]s, %[3]s)) as re_vals_%[2]d),"+
		"arrayFilter((x,y) -> x != '' AND y != '', re_vals_%[2]d, re_lbls_%[2]d))",
		strings.Join(strLabels, ","),
		id,
		strRe,
		strCol), nil
}
