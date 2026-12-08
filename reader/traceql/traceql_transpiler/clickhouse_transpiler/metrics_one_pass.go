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
// of its evaluated result.
func onePassOf(pipeline *traceql_ir.Pipeline) *onePassRead {
	filter, ok := loneFilter(pipeline)
	if !ok {
		return nil
	}
	if filter == nil {
		return &onePassRead{}
	}
	// A filter over no attribute key runs on the read itself.
	if keys, err := fieldKeys(filter); err == nil && len(keys) == 0 {
		return &onePassRead{Filter: filter}
	}
	return nil
}

// loneFilter is the filter of a pipeline that is a lone selector, nil for
// `{}`. Select and coalesce stages keep the spans they get, so they don't count.
func loneFilter(pipeline *traceql_ir.Pipeline) (filter traceql_ir.FieldExpr, ok bool) {
	filters := &traceql_ir.Pipeline{}
	for _, e := range pipeline.Elements {
		switch e.(type) {
		case *traceql_ir.Select, *traceql_ir.Coalesce:
		default:
			filters.Elements = append(filters.Elements, e)
		}
	}
	if len(filters.Elements) == 0 {
		return nil, true
	}
	selector, ok := loneSelector(filters)
	if !ok {
		return nil, false
	}
	return selector.Filter, true
}

// LoneSelector reports whether query is a lone selector, whose metrics count
// the rows that pass its filter, not every row of its span ids.
func LoneSelector(query *traceql_ir.Query) bool {
	_, ok := loneFilter(&query.Pipeline)
	return ok
}

// rowFilterOf is what the filter of a lone selector requires of each traces
// row, or nil when that is nothing or pipeline is no lone selector.
func rowFilterOf(pipeline *traceql_ir.Pipeline) traceql_ir.FieldExpr {
	filter, ok := loneFilter(pipeline)
	if !ok || filter == nil {
		return nil
	}
	return rowPart(filter)
}

// rowPart is a condition over no attribute key that holds wherever e does, or
// nil when it finds none: it looks inside && and || only.
func rowPart(e traceql_ir.FieldExpr) traceql_ir.FieldExpr {
	op, ok := e.(*traceql_ir.BinaryOp)
	if !ok || !traceql_ir.IsLogical(op.Op) {
		if keys, err := fieldKeys(e); err == nil && len(keys) == 0 {
			return e
		}
		return nil
	}
	lhs, rhs := rowPart(op.LHS), rowPart(op.RHS)
	switch {
	case lhs != nil && rhs != nil:
		return &traceql_ir.BinaryOp{Op: op.Op, LHS: lhs, RHS: rhs}
	case op.Op == "||":
		return nil
	case lhs != nil:
		return lhs
	}
	return rhs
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
