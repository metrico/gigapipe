package clickhouse_transpiler

import (
	"fmt"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/timerange"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// SelectTagsPlanner reads the attribute keys of the result spans of Result,
// an evaluated spanset expression.
type SelectTagsPlanner struct {
	Result shared.SQLRequestPlanner
	Prefix string
}

func (s *SelectTagsPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	return selectAttrs(ctx, s.Result, s.Prefix, "key")
}

// selectAttrs reads the distinct values of col, key or val, of the attribute
// rows of result's spans that pass where, in order, up to ctx.Limit and the
// first one past ctx.AutocompleteMaxBytes.
func selectAttrs(ctx *shared.PlannerContext, result shared.SQLRequestPlanner, prefix string, col string,
	where ...sql.SQLCondition) (sql.ISelect, error) {
	withResult, withIds, err := resultSpanIds(ctx, result, prefix)
	if err != nil {
		return nil, err
	}
	dateFrom, dateTo := timerange.SpanDate("traces_idx.date", ctx.From, ctx.To)
	tsFrom, tsTo := timerange.SpanStart("traces_idx.timestamp_ns", ctx.From.UnixNano(), ctx.To.UnixNano())
	res := sql.NewSelect().
		With(withResult, withIds).
		Select(sql.NewSimpleCol("traces_idx."+col, col)).
		From(sql.NewSimpleCol(attrsTable(ctx), "traces_idx")).
		AndWhere(dateFrom, dateTo, tsFrom, tsTo).
		AndWhere(where...).
		GroupBy(sql.NewRawObject(col)).
		OrderBy(sql.NewOrderBy(sql.NewRawObject(col), sql.ORDER_BY_DIRECTION_ASC))
	if ctx.Limit > 0 {
		res.Limit(sql.NewIntVal(ctx.Limit))
	}
	res = keepResultSpans(ctx, res, withIds, "traces_idx")
	if ctx.AutocompleteMaxBytes > 0 {
		res = untilMaxBytes(res, prefix, col, ctx.AutocompleteMaxBytes)
	}
	return res, nil
}

// untilMaxBytes keeps the rows of sel, in col's order, that follow less than
// maxBytes of col's text. The last one may go past maxBytes.
func untilMaxBytes(sel sql.ISelect, prefix string, col string, maxBytes int) sql.ISelect {
	listed := sql.NewWith(sel, prefix+"listed")
	sized := sql.NewWith(sql.NewSelect().
		Select(
			sql.NewRawObject(col),
			sql.NewSimpleCol(fmt.Sprintf(
				"sum(length(%s)) OVER (ORDER BY %[1]s ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)", col),
				"bytes_before")).
		From(sql.NewWithRef(listed)), prefix+"sized")
	return sql.NewSelect().
		With(listed, sized).
		Select(sql.NewRawObject(col)).
		From(sql.NewWithRef(sized)).
		AndWhere(sql.Lt(sql.NewRawObject("bytes_before"), sql.NewIntVal(int64(maxBytes)))).
		OrderBy(sql.NewOrderBy(sql.NewRawObject(col), sql.ORDER_BY_DIRECTION_ASC))
}
