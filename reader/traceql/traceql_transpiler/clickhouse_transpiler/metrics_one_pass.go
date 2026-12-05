package clickhouse_transpiler

import (
	"slices"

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
	// A pivot folds when it has no attribute keys or reads the root flag.
	if !(&simpleExpressionPlanner{selector: selector}).analyze() {
		pivot, err := newFieldPivotFor(selector.Filter)
		if err == nil && (len(pivot.keys) == 0 || pivot.root) {
			return &onePassRead{Filter: selector.Filter}
		}
	}
	return &onePassRead{Result: result}
}

// onePass reads the spans of m.OnePass over ctx's traces table, with the
// stored values of its nested-set columns. The read's filter takes attributes,
// if it has any, from a pivot that also bounds the read.
func (m *metricsSpansPlanner) onePass(ctx *shared.PlannerContext) (sql.ISelect, error) {
	spans := metricsTracesRead(ctx)
	pairsOf := func(with *sql.With) sql.ISelect {
		return sql.NewSelect().Select(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")).
			From(sql.NewWithRef(with))
	}
	var withs []*sql.With
	var pivot *fieldPivot
	var withAttrs *sql.With
	cols := m.NestedSet
	switch {
	case m.OnePass.Result != nil:
		main, err := m.OnePass.Result.Process(ctx)
		if err != nil {
			return nil, err
		}
		result := sql.NewWith(main, m.Prefix+"result_spans")
		withs = append(withs, result)
		// The trace_id semi-join prunes by the primary key; the pair keeps the spans.
		traces := sql.NewSelect().Select(sql.NewRawObject("trace_id")).From(sql.NewWithRef(result))
		spans.AndWhere(inSubquery(ctx, sql.NewRawObject("traces.trace_id"), traces)).
			AndWhere(inSubquery(ctx, sql.NewRawObject("(traces.trace_id, traces.span_id)"), pairsOf(result)))
	case m.OnePass.Filter == nil:
		restrictOperand(ctx, spans)
	default:
		var err error
		if pivot, err = newFieldPivotFor(m.OnePass.Filter); err != nil {
			return nil, err
		}
		if pivot.root {
			spans.Select(append(spans.GetSelect(), sql.NewSimpleCol(rootColumn, "_root"))...)
		}
		cols = slices.Clone(cols)
		for _, col := range pivot.nestedSet {
			if !slices.Contains(cols, col) {
				cols = append(cols, col)
			}
		}
		if len(pivot.keys) == 0 {
			restrictOperand(ctx, spans)
			break
		}
		attrs := pivot.spans(ctx)
		restrictOperand(ctx, attrs)
		withAttrs = sql.NewWith(attrs, m.Prefix+"metrics_attrs")
		withs = append(withs, withAttrs)
		spans.AndWhere(inSubquery(ctx, sql.NewRawObject("(traces.trace_id, traces.span_id)"), pairsOf(withAttrs)))
	}
	if len(cols) == 0 && pivot == nil {
		return spans.With(withs...), nil
	}
	withSpans := sql.NewWith(spans, m.Prefix+"metrics_traces")
	s := withSpans.GetAlias()
	sel := columnsOf(s, "trace_id", "span_id", "timestamp_ns", "duration_ns", "name", "service_name")
	res := sql.NewSelect().From(sql.NewWithRef(withSpans))
	withs = append(withs, withSpans)
	if withAttrs != nil {
		res.AddJoin(sql.NewJoin("inner", sql.NewWithRef(withAttrs), sameSpan(s+".span_id", withAttrs.GetAlias()+".span_id")))
	}
	if len(cols) > 0 {
		ns := joinNestedSet(ctx, cols, traceIdsOf(withSpans), nil, s, m.Prefix+"metrics_nested_set", nestedSetCol.metrics)
		sel = append(sel, ns.cols...)
		withs = append(withs, ns.with)
		res.AddJoin(ns.join)
	}
	if pivot != nil {
		fields := &fieldSQL{attr: pivot.column, duration: s + ".duration_ns", nestedSet: nestedSetCol.metrics, root: s + "._root"}
		if withAttrs != nil {
			fields.duration = withAttrs.GetAlias() + ".duration"
		}
		cond, err := fields.filter(m.OnePass.Filter)
		if err != nil {
			return nil, err
		}
		res.AndWhere(rawCond(cond))
	}
	return res.With(withs...).Select(sel...), nil
}
