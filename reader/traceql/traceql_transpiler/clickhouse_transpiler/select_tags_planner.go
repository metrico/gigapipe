package clickhouse_transpiler

import (
	"fmt"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/timerange"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// SelectTagsPlanner reads the attribute keys of the spans in the external ids
// table Ids, or of the result spans of Result when Ids is empty.
type SelectTagsPlanner struct {
	Ids string
	// Result, when Ids is empty, is the spanset read in the same statement.
	Result shared.SQLRequestPlanner
}

func (s *SelectTagsPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	return selectAttrsOf(ctx, s.Ids, s.Result, "key")
}

// selectAttrs reads the distinct values of col, key or val, of the attribute
// rows of the spans in the external ids table ids that pass where, in order,
// up to ctx.Limit and the first one past ctx.AutocompleteMaxBytes.
func selectAttrs(ctx *shared.PlannerContext, ids string, col string, where ...sql.SQLCondition) sql.ISelect {
	withRows, withIds := idsTableSpanIds(ids, "")
	return attrsOf(ctx, withRows, withIds, inSubquery(ctx, sql.NewRawObject("traces_idx.trace_id"), traceIdsOf(withRows)), col, where...)
}

// selectAttrsOf reads col of the spans in the external ids table ids or, when
// ids is empty, of result's spans in the same statement.
func selectAttrsOf(ctx *shared.PlannerContext, ids string, result shared.SQLRequestPlanner, col string,
	where ...sql.SQLCondition) (sql.ISelect, error) {
	if ids != "" {
		return selectAttrs(ctx, ids, col, where...), nil
	}
	withResult, withIds, err := resultSpanIds(ctx, result, "")
	if err != nil {
		return nil, err
	}
	var portion sql.SQLCondition
	if r := ctx.RandomFilter; r.TraceIDRanges && r.Max > 0 {
		portion = rawCond(traceIDPortionSQLOf("traces_idx.trace_id", r.Max, r.I))
	}
	return attrsOf(ctx, withResult, withIds, portion, col, where...), nil
}

// attrsOf reads col of the spans of withIds; traceIn, when set, bounds the read
// to their traces or to the current trace_id range portion.
func attrsOf(ctx *shared.PlannerContext, withRows, withIds *sql.With, traceIn sql.SQLCondition, col string,
	where ...sql.SQLCondition) sql.ISelect {
	dateFrom, dateTo := timerange.SpanDate("traces_idx.date", ctx.From, ctx.To)
	tsFrom, tsTo := timerange.SpanStart("traces_idx.timestamp_ns", ctx.From.UnixNano(), ctx.To.UnixNano())
	res := sql.NewSelect().
		With(withRows, withIds).
		Select(sql.NewSimpleCol("traces_idx."+col, col)).
		From(sql.NewSimpleCol(attrsTable(ctx), "traces_idx")).
		AndWhere(dateFrom, dateTo, tsFrom, tsTo).
		AndWhere(where...).
		GroupBy(sql.NewRawObject(col)).
		OrderBy(sql.NewOrderBy(sql.NewRawObject(col), sql.ORDER_BY_DIRECTION_ASC))
	if ctx.Limit > 0 {
		res.Limit(sql.NewIntVal(ctx.Limit))
	}
	if traceIn != nil {
		res.AndWhere(traceIn)
	}
	res = keepResultSpans(ctx, res, withIds, "traces_idx")
	if ctx.AutocompleteMaxBytes > 0 {
		res = untilMaxBytes(res, col, ctx.AutocompleteMaxBytes)
	}
	return res
}

// untilMaxBytes keeps the rows of sel, in col's order, that follow less than
// maxBytes of col's text. The last one may go past maxBytes.
func untilMaxBytes(sel sql.ISelect, col string, maxBytes int) sql.ISelect {
	listed := sql.NewWith(sel, "listed")
	sized := sql.NewWith(sql.NewSelect().
		Select(
			sql.NewRawObject(col),
			sql.NewSimpleCol(fmt.Sprintf(
				"sum(length(%s)) OVER (ORDER BY %[1]s ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)", col),
				"bytes_before")).
		From(sql.NewWithRef(listed)), "sized")
	return sql.NewSelect().
		With(listed, sized).
		Select(sql.NewRawObject(col)).
		From(sql.NewWithRef(sized)).
		AndWhere(sql.Lt(sql.NewRawObject("bytes_before"), sql.NewIntVal(int64(maxBytes)))).
		OrderBy(sql.NewOrderBy(sql.NewRawObject(col), sql.ORDER_BY_DIRECTION_ASC))
}
