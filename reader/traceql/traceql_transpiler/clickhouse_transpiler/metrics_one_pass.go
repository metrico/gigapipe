package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// onePassRead is a metrics read that finds a query's spans in the traces table
// itself: those Filter holds for, or every span when Filter is nil.
type onePassRead struct {
	Filter traceql_ir.FieldExpr
}

// onePassOf is the one-pass read of pipeline, or nil when its spans are those
// of its evaluated result. Select and coalesce stages keep the spans they get,
// so they don't decide the read.
func onePassOf(pipeline *traceql_ir.Pipeline) *onePassRead {
	filters := &traceql_ir.Pipeline{}
	for _, e := range pipeline.Elements {
		switch e.(type) {
		case *traceql_ir.Select, *traceql_ir.Coalesce:
		default:
			filters.Elements = append(filters.Elements, e)
		}
	}
	if len(filters.Elements) == 0 {
		return &onePassRead{}
	}
	selector, ok := loneSelector(filters)
	if !ok {
		return nil
	}
	if selector.Filter == nil {
		return &onePassRead{}
	}
	// A filter over no attribute key runs on the read itself.
	if !(&simpleExpressionPlanner{selector: selector}).analyze() {
		pivot, err := newFieldPivotFor(selector.Filter)
		if err == nil && len(pivot.keys) == 0 {
			return &onePassRead{Filter: selector.Filter}
		}
	}
	return nil
}

// onePass reads the spans of m.OnePass over ctx's traces table.
func (m *metricsSpansPlanner) onePass(ctx *shared.PlannerContext) (sql.ISelect, error) {
	spans := metricsTracesRead(ctx)
	if m.OnePass.Filter == nil {
		restrictOperand(ctx, spans)
		return spans, nil
	}
	pivot, err := newFieldPivotFor(m.OnePass.Filter)
	if err != nil {
		return nil, err
	}
	restrictOperand(ctx, spans)
	withSpans := sql.NewWith(spans, m.Prefix+"metrics_traces")
	s := withSpans.GetAlias()
	cond, err := (&fieldSQL{attr: pivot.column, duration: s + ".duration_ns"}).filter(m.OnePass.Filter)
	if err != nil {
		return nil, err
	}
	cols := make([]sql.SQLObject, 0, 6)
	for _, col := range []string{"trace_id", "span_id", "timestamp_ns", "duration_ns", "name", "service_name"} {
		cols = append(cols, sql.NewSimpleCol(s+"."+col, col))
	}
	return sql.NewSelect().With(withSpans).Select(cols...).From(sql.NewWithRef(withSpans)).
		AndWhere(rawCond(cond)), nil
}
