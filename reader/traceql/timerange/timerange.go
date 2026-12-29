// Package timerange holds the query time-range predicates for TraceQL search,
// autocomplete and metrics.
package timerange

import (
	"time"

	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// SpanStart returns the lower and upper bounds restricting col, a span start
// time in ns, to (fromNs, toNs].
func SpanStart(col string, fromNs, toNs int64) (lower, upper sql.SQLCondition) {
	c := sql.NewRawObject(col)
	return sql.Gt(c, sql.NewIntVal(fromNs)), sql.Le(c, sql.NewIntVal(toNs))
}

// SpanDate returns bounds restricting col, a span's date, to the UTC date of
// from through the UTC date of to.
func SpanDate(col string, from, to time.Time) (lower, upper sql.SQLCondition) {
	c := sql.NewRawObject(col)
	return sql.Ge(c, sql.NewStringVal(from.UTC().Format(time.DateOnly))),
		sql.Le(c, sql.NewStringVal(to.UTC().Format(time.DateOnly)))
}
