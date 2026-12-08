package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/timerange"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// SpanRead starts a statement over span rows aliased main.
type SpanRead func() sql.ISelect

// ReadBuild builds a statement over read; cluster reports a Distributed read.
type ReadBuild func(read SpanRead, cluster bool) (sql.ISelect, error)

// ReadsRows reports whether m finds its spans in the traces rows alone: a lone
// selector whose filter reads no attribute key and no nested-set field, of a
// function that reads no nested-set field.
func (m *MetricsPlan) ReadsRows() bool {
	return m.spans != nil && m.spans.OnePass != nil && m.spans.OnePass.Attrs == nil &&
		len(m.spans.NestedSet) == 0 && len(m.spans.OnePass.NestedSet) == 0
}

// OverRows is a statement built by build over the traces rows m's filter holds
// for, a copy of a span being a row of its own; m is a ReadsRows plan.
func (m *MetricsPlan) OverRows(build ReadBuild) shared.SQLRequestPlanner {
	return &storedRows{filter: m.spans.OnePass.Filter, sample: m.mainSample, build: build}
}

type storedRows struct {
	filter traceql_ir.FieldExpr
	sample sql.SQLCondition
	build  ReadBuild
}

func (s *storedRows) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	filter, err := rowCond(s.filter, "main", nil, nil)
	if err != nil {
		return nil, err
	}
	return s.build(storedRowsRead(ctx, filter, s.sample), ctx.IsCluster)
}

// storedRowsRead reads every stored row of ctx's traces table that starts in
// its range, passes filter and is in the sample, as main.
func storedRowsRead(ctx *shared.PlannerContext, filter, sample sql.SQLCondition) SpanRead {
	return func() sql.ISelect {
		tsFrom, tsTo := timerange.SpanStart("main.timestamp_ns", ctx.From.UnixNano(), ctx.To.UnixNano())
		read := sql.NewSelect().
			From(sql.NewSimpleCol(tracesTable(ctx), "main")).
			AndWhere(tsFrom, tsTo)
		if filter != nil {
			read.AndWhere(filter)
		}
		restrictOperand(sampled(ctx, sample), read)
		return read
	}
}
