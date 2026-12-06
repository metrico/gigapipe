package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/timerange"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// RowAttrsPlanner reads the distinct values of Col, key or val, of the
// attribute rows in range that pass Where.
type RowAttrsPlanner struct {
	Col   string
	Where []sql.SQLCondition
}

func (r *RowAttrsPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	return selectRows(ctx, r.Col, r.Where...), nil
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
	Result     shared.SQLRequestPlanner
	Prefix     string
	Col        string
	Where      []sql.SQLCondition
	Structural bool
}

func (r *resultAttrsPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	if !ctx.IsCluster {
		return r.read(ctx, ctx)
	}
	local := localContext(ctx)
	// This form needs no settings.
	if !r.Structural && shardSettingsRefused(ctx) {
		return r.read(ctx, local)
	}
	shard, err := r.read(local, local)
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

// read reads the attribute rows over ctx's tables and matches the spans over
// resultCtx's, which are not Distributed on a cluster.
func (r *resultAttrsPlanner) read(ctx, resultCtx *shared.PlannerContext) (sql.ISelect, error) {
	main, err := r.Result.Process(resultCtx)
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
