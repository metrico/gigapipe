package clickhouse_transpiler

import (
	"slices"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// onePassRead is a metrics read that finds a query's spans in the traces table
// itself: those Filter holds for, or every span when Filter is nil. NestedSet
// lists the nested-set columns Filter reads. Attrs, when set, is the pivot of
// the attribute keys a root filter sits beside.
type onePassRead struct {
	Filter    traceql_ir.FieldExpr
	NestedSet []nestedSetCol
	Attrs     *fieldPivot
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
	pivot, err := pivotOf(selector.Filter)
	switch {
	case err != nil:
		return nil
	case len(pivot.keys) == 0:
		// A filter over no attribute key runs on the read itself, with the
		// stored nested-set values it reads joined on.
		return &onePassRead{Filter: selector.Filter, NestedSet: pivot.nestedSet}
	case pivot.root && !(&simpleExpressionPlanner{selector: selector}).analyze():
		// A root filter beside attribute keys folds onto the read, which takes
		// the keys from one pivot.
		return &onePassRead{Filter: selector.Filter, NestedSet: pivot.nestedSet, Attrs: pivot}
	}
	return nil
}

// onePass reads the spans of m.OnePass over ctx's traces table, with the
// stored values of the nested-set columns the function and the filter read,
// and the attribute keys of m.OnePass.Attrs from a pivot that also bounds the
// read. Each stored row of a span joins the one pivot row of the span.
func (m *metricsSpansPlanner) onePass(ctx *shared.PlannerContext) (sql.ISelect, error) {
	spans := metricsTracesRead(ctx)
	var cols []nestedSetCol
	for _, col := range append(slices.Clone(m.NestedSet), m.OnePass.NestedSet...) {
		if !slices.Contains(cols, col) {
			cols = append(cols, col)
		}
	}
	attrs := m.OnePass.Attrs
	if attrs == nil {
		restrictOperand(ctx, spans)
	}
	if len(cols) == 0 && attrs == nil {
		filter, err := rowCond(m.OnePass.Filter, "traces", nil, nil)
		if err != nil {
			return nil, err
		}
		if filter != nil {
			spans.AndWhere(filter)
		}
		return spans, nil
	}
	var withs []*sql.With
	var withAttrs *sql.With
	if attrs != nil {
		read := attrs.spans(ctx)
		restrictOperand(ctx, read)
		withAttrs = sql.NewWith(read, m.Prefix+"metrics_attrs")
		withs = append(withs, withAttrs)
		pairs := sql.NewSelect().Select(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")).
			From(sql.NewWithRef(withAttrs))
		spans.AndWhere(inSubquery(ctx, sql.NewRawObject("(traces.trace_id, traces.span_id)"), pairs))
	}
	spans.Select(append(spans.GetSelect(), sql.NewSimpleCol("traces.parent_id", "parent_id"))...)
	withSpans := sql.NewWith(spans, m.Prefix+"metrics_traces")
	withs = append(withs, withSpans)
	s := withSpans.GetAlias()
	sel := columnsOf(s, "trace_id", "span_id", "timestamp_ns", "duration_ns", "name", "service_name")
	res := sql.NewSelect().From(sql.NewWithRef(withSpans))
	if withAttrs != nil {
		res.AddJoin(sql.NewJoin("inner", sql.NewWithRef(withAttrs), sameSpan(s+".span_id", withAttrs.GetAlias()+".span_id")))
	}
	var nestedSet func(nestedSetCol) string
	if len(cols) > 0 {
		ns := joinNestedSet(ctx, cols, traceIdsOf(withSpans), nil, s, m.Prefix+"metrics_nested_set", nestedSetCol.metrics)
		withs = append(withs, ns.with)
		sel = append(sel, ns.cols...)
		res.AddJoin(ns.join)
		v := ns.with.GetAlias()
		nestedSet = func(col nestedSetCol) string { return col.valueIn(v) }
	}
	filter, err := rowCond(m.OnePass.Filter, s, attrs, nestedSet)
	if err != nil {
		return nil, err
	}
	if filter != nil {
		res.AndWhere(filter)
	}
	return res.With(withs...).Select(sel...), nil
}

// rowCond is filter as a condition on the traces rows aliased table, or nil
// without a filter. Attributes come from the columns of attrs, a pivot joined
// to the rows, if the filter reads any; a row with no parent id is a root; and
// nestedSet is the value of a nested-set column.
func rowCond(filter traceql_ir.FieldExpr, table string, attrs *fieldPivot,
	nestedSet func(nestedSetCol) string) (sql.SQLCondition, error) {
	if filter == nil {
		return nil, nil
	}
	if attrs == nil {
		attrs = &fieldPivot{}
	}
	fields := &fieldSQL{
		attr:      attrs.column,
		duration:  table + ".duration_ns",
		root:      "(" + table + ".parent_id = '')",
		nestedSet: nestedSet,
	}
	cond, err := fields.filter(filter)
	if err != nil {
		return nil, err
	}
	return rawCond(cond), nil
}
