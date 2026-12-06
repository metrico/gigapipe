package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/timerange"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// SelectTagsPlanner reads the attribute keys of the spans listed in
// SearchResultTable.
type SelectTagsPlanner struct {
	Prefix string
}

func (s *SelectTagsPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	return selectAttrs(ctx, s.Prefix, "key"), nil
}

// RowAttrsPlanner reads the distinct values of Col, key or val, of the
// attribute rows in range that pass Where.
type RowAttrsPlanner struct {
	Col   string
	Where []sql.SQLCondition
}

func (r *RowAttrsPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	return selectRows(ctx, r.Col, r.Where...), nil
}

// selectAttrs reads the distinct values of col, key or val, of the attribute
// rows of the spans listed in SearchResultTable that pass where, in order and
// up to ctx.Limit.
func selectAttrs(ctx *shared.PlannerContext, prefix string, col string,
	where ...sql.SQLCondition) sql.ISelect {
	withRows, withTraceIds, withSpanIds := idsOf(SearchResultTable, prefix)
	conds := append([]sql.SQLCondition{
		plainIn(sql.NewRawObject("traces_idx.trace_id"), sql.NewWithRef(withTraceIds)),
		plainIn(sql.NewRawObject("(traces_idx.trace_id, traces_idx.span_id)"), sql.NewWithRef(withSpanIds)),
	}, where...)
	return selectRows(ctx, col, conds...).With(withRows, withTraceIds, withSpanIds)
}

// selectRows reads the distinct values of col of the attribute rows in range
// that pass where, in order and up to ctx.Limit.
func selectRows(ctx *shared.PlannerContext, col string, where ...sql.SQLCondition) sql.ISelect {
	dateFrom, dateTo := timerange.SpanDate("date", ctx.From, ctx.To)
	tsFrom, tsTo := timerange.SpanStart("traces_idx.timestamp_ns", ctx.From.UnixNano(), ctx.To.UnixNano())
	res := sql.NewSelect().
		Select(sql.NewSimpleCol(col, col)).
		From(sql.NewSimpleCol(attrsTable(ctx), "traces_idx")).
		AndWhere(
			dateFrom, dateTo,
			tsFrom,
			tsTo).
		AndWhere(where...).
		GroupBy(sql.NewRawObject(col)).
		OrderBy(sql.NewOrderBy(sql.NewRawObject(col), sql.ORDER_BY_DIRECTION_ASC))
	keepPortion(ctx, res)
	if ctx.Limit > 0 {
		res.Limit(sql.NewIntVal(ctx.Limit))
	}
	return res
}

// resultAttrsPlanner reads the distinct values of Col of the attribute rows of
// Result's spans that pass Where. On a cluster each shard matches and reads
// its own spans and the coordinator merges the values.
type resultAttrsPlanner struct {
	Result shared.SQLRequestPlanner
	Prefix string
	Col    string
	Where  []sql.SQLCondition
}

func (r *resultAttrsPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	if !ctx.IsCluster {
		return r.read(ctx)
	}
	shard, err := r.read(localContext(ctx))
	if err != nil {
		return nil, err
	}
	res, err := onEachShard(ctx, shard, r.Col)
	if err != nil {
		return nil, err
	}
	res = res.GroupBy(sql.NewRawObject(r.Col)).
		OrderBy(sql.NewOrderBy(sql.NewRawObject(r.Col), sql.ORDER_BY_DIRECTION_ASC))
	if ctx.Limit > 0 {
		res = res.Limit(sql.NewIntVal(ctx.Limit))
	}
	return clusterSettings(ctx, res), nil
}

func (r *resultAttrsPlanner) read(ctx *shared.PlannerContext) (sql.ISelect, error) {
	main, err := r.Result.Process(ctx)
	if err != nil {
		return nil, err
	}
	withResult := sql.NewWith(main, r.Prefix+"result_spans")
	withIds := sql.NewWith(sql.NewSelect().
		Select(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")).
		From(sql.NewWithRef(withResult)), r.Prefix+"result_span_ids")
	conds := append([]sql.SQLCondition{
		plainIn(sql.NewRawObject("(traces_idx.trace_id, traces_idx.span_id)"), sql.NewWithRef(withIds)),
	}, r.Where...)
	return selectRows(ctx, r.Col, conds...).With(withResult, withIds), nil
}
