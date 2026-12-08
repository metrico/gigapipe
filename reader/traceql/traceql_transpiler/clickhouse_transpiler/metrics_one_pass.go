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
	if keys, err := fieldKeys(selector.Filter); err == nil && len(keys) == 0 {
		return &onePassRead{Filter: selector.Filter}
	}
	return nil
}

// onePass reads the spans of m.OnePass over ctx's traces table.
func (m *metricsSpansPlanner) onePass(ctx *shared.PlannerContext) (sql.ISelect, error) {
	filter, err := rowCond(m.OnePass.Filter, "traces")
	if err != nil {
		return nil, err
	}
	spans := metricsTracesRead(ctx)
	if filter != nil {
		spans.AndWhere(filter)
	}
	restrictOperand(ctx, spans)
	return spans, nil
}

// rowCond is filter, which reads no attribute key, as a condition on the
// traces rows aliased table, or nil without a filter.
func rowCond(filter traceql_ir.FieldExpr, table string) (sql.SQLCondition, error) {
	if filter == nil {
		return nil, nil
	}
	cond, err := (&fieldSQL{attr: (&fieldPivot{}).column, duration: table + ".duration_ns"}).filter(filter)
	if err != nil {
		return nil, err
	}
	return rawCond(cond), nil
}
