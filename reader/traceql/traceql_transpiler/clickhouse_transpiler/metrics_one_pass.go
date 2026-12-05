package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// onePassRead is how a metrics read finds a query's spans without an ids statement:
// the span rows of Result when set, else those Filter holds for, else every span.
type onePassRead struct {
	Result shared.SQLRequestPlanner
	Filter traceql_ir.FieldExpr
}

// onePassOf is the read of pipeline, whose span rows are result. Select and
// coalesce stages keep the spans they get, so they don't decide the read.
func onePassOf(pipeline *traceql_ir.Pipeline, result shared.SQLRequestPlanner) *onePassRead {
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
		return &onePassRead{Result: result}
	}
	if selector.Filter == nil {
		return &onePassRead{}
	}
	// A filter over no attribute key runs on the read itself.
	if !(&simpleExpressionPlanner{selector: selector}).analyze() {
		pivot, err := newFieldPivotFor(selector.Filter)
		if err == nil && len(pivot.keys) == 0 && len(pivot.nestedSet) == 0 && !pivot.root {
			return &onePassRead{Filter: selector.Filter}
		}
	}
	return &onePassRead{Result: result}
}

// onePass reads the spans of m.OnePass over ctx's traces table.
func (m *metricsSpansPlanner) onePass(ctx *shared.PlannerContext) (sql.ISelect, error) {
	spans := metricsTracesRead(ctx)
	switch {
	case m.OnePass.Result != nil:
		main, err := m.OnePass.Result.Process(ctx)
		if err != nil {
			return nil, err
		}
		result := sql.NewWith(main, m.Prefix+"result_spans")
		// The trace_id semi-join prunes by the primary key; the pair keeps the spans.
		traces := sql.NewSelect().Select(sql.NewRawObject("trace_id")).From(sql.NewWithRef(result))
		pairs := sql.NewSelect().Select(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")).
			From(sql.NewWithRef(result))
		return spans.With(result).
			AndWhere(inSubquery(ctx, sql.NewRawObject("traces.trace_id"), traces)).
			AndWhere(inSubquery(ctx, sql.NewRawObject("(traces.trace_id, traces.span_id)"), pairs)), nil
	case m.OnePass.Filter == nil:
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
