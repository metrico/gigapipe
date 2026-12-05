package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/timerange"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// SpanRead starts a statement over span rows aliased main.
type SpanRead func() sql.ISelect

// ReadBuild builds a statement over read; cluster reports a Distributed read.
type ReadBuild func(read SpanRead, cluster bool) (sql.ISelect, error)

// EverySpan reports whether m reads every span in range: a lone `{}` with no
// nested-set field.
func (m *MetricsPlan) EverySpan() bool {
	if m.spans == nil || m.spans.OnePass == nil || len(m.spans.NestedSet) > 0 {
		return false
	}
	return m.spans.OnePass.Result == nil && m.spans.OnePass.Filter == nil
}

// OverRows is a statement built by build over the traces rows, a copy of a span
// being a row of its own; m is an EverySpan plan.
func (m *MetricsPlan) OverRows(build ReadBuild) shared.SQLRequestPlanner {
	return &everySpanRows{sample: m.mainSample, build: build}
}

type everySpanRows struct {
	sample sql.SQLCondition
	build  ReadBuild
}

func (e *everySpanRows) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	return e.build(everySpanRead(ctx, e.sample), ctx.IsCluster)
}

// everySpanRead reads the rows of ctx's traces table that start in its range,
// in the sample, as main. Every row counts, so a span stored twice has two.
func everySpanRead(ctx *shared.PlannerContext, sample sql.SQLCondition) SpanRead {
	return func() sql.ISelect {
		tsFrom, tsTo := timerange.SpanStart("main.timestamp_ns", ctx.From.UnixNano(), ctx.To.UnixNano())
		read := sql.NewSelect().
			From(sql.NewSimpleCol(tracesTable(ctx), "main")).
			AndWhere(tsFrom, tsTo)
		restrictOperand(sampled(ctx, sample), read)
		return read
	}
}
