package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/timerange"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

type AllTagsRequestPlanner struct {
}

func (a *AllTagsRequestPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	dateFrom, dateTo := timerange.SpanDate("date", ctx.From, ctx.To)
	res := sql.NewSelect().
		Distinct(true).
		Select(sql.NewSimpleCol("key", "key")).
		From(sql.NewRawObject(ctx.TracesKVDistTable)).
		AndWhere(dateFrom, dateTo)
	return orderAndLimit(res, "key", ctx.Limit), nil
}

// orderAndLimit sorts the autocomplete suggestions of col and keeps the first
// limit of them, as the filtered tags and values requests do.
func orderAndLimit(sel sql.ISelect, col string, limit int64) sql.ISelect {
	if limit > 0 {
		sel.OrderBy(sql.NewOrderBy(sql.NewRawObject(col), sql.ORDER_BY_DIRECTION_ASC)).
			Limit(sql.NewIntVal(limit))
	}
	return sel
}
