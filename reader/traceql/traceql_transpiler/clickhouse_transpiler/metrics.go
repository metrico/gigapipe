package clickhouse_transpiler

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/timerange"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// MetricsBuild builds a metrics query reading spans, a CTE with one row per
// span: trace_id, span_id, timestamp_ns, duration_ns, name, service_name and
// the MetricsNestedSetColumn of each nested-set field the function reads.
type MetricsBuild func(spans *sql.With) (sql.ISelect, error)

// CompareBuild builds compare() from two CTEs shaped like MetricsBuild's:
// baseline, the result spans over the baseline window, and selection, the
// spans of the selection filter over the query range, or nil for `{}`.
type CompareBuild func(baseline, selection *sql.With) (sql.ISelect, error)

// MetricsPlan is a metrics query: Metrics is its statement.
type MetricsPlan struct {
	Metrics shared.SQLRequestPlanner
	// spans are a PlanMetrics plan's spans, nil for compare().
	spans *metricsSpansPlanner
	// sample is the query's hash sample over the spans.
	sample sql.SQLCondition
	// mainSample is the query's hash sample over rows aliased main.
	mainSample sql.SQLCondition
	gate       func(shared.SQLRequestPlanner) shared.SQLRequestPlanner
}

// PlanMetrics plans a metrics query over the spans a search for it returns in
// the query range, uncapped. A lone selector the traces table can filter itself
// reads it directly; any other query keeps the spans of its evaluated result.
func PlanMetrics(query *traceql_ir.Query, build MetricsBuild) (*MetricsPlan, error) {
	p := &planner{query: query}
	result, err := p.planQuery()
	if err != nil {
		return nil, err
	}
	spans := &metricsSpansPlanner{Result: result, Prefix: p.getPrefix(), NestedSet: metricsNestedSet(query.Metrics)}
	if !query.NeedsWholeTrace() {
		spans.OnePass = onePassOf(&query.Pipeline)
	}
	plan := &MetricsPlan{spans: spans, sample: sampleFilter(query), mainSample: sampleOf(query, "main."),
		gate: p.structuralGate}
	plan.Metrics, err = plan.Over(build)
	return plan, err
}

// Over is a metrics statement built by build over m's spans, like m.Metrics;
// m is a PlanMetrics plan.
func (m *MetricsPlan) Over(build MetricsBuild) (shared.SQLRequestPlanner, error) {
	if m.spans == nil {
		return nil, errors.New("compare() has no metrics statement over its spans")
	}
	return m.gate(&metricsPlanner{Spans: m.spans, Sample: m.sample, Build: build}), nil
}

// PlanCompare plans compare(): the query's result spans over
// [baselineFrom, baselineTo] are the baseline, and the spans of the selection
// filter over the query range are the selection. Each reads its spans as
// PlanMetrics does.
func PlanCompare(query *traceql_ir.Query, selection traceql_ir.FieldExpr,
	baselineFrom, baselineTo time.Time, build CompareBuild) (*MetricsPlan, error) {
	p := &planner{query: query}
	result, err := p.planQuery()
	if err != nil {
		return nil, err
	}
	baseline := &metricsSpansPlanner{Result: result, Prefix: p.getPrefix()}
	if !query.NeedsWholeTrace() {
		baseline.OnePass = onePassOf(&query.Pipeline)
	}
	res := &comparePlanner{Baseline: baseline, BaselineFrom: baselineFrom, BaselineTo: baselineTo,
		Sample: sampleFilter(query), Build: build}
	if selection != nil {
		expr, err := p.operand(&traceql_ir.Selector{Filter: selection}).planner()
		if err != nil {
			return nil, err
		}
		filter := &pipelinePlanner{
			Stages: []pipelineStage{&spansetStage{Expr: expr}},
			Prefix: p.getPrefix(),
		}
		selector := &traceql_ir.Pipeline{Elements: []traceql_ir.Element{&traceql_ir.Selector{Filter: selection}}}
		res.Selection = &metricsSpansPlanner{Result: filter, OnePass: onePassOf(selector), Prefix: p.getPrefix()}
	}
	return &MetricsPlan{Metrics: p.structuralGate(res)}, nil
}

// sampleFilter is the hash sample of the query's sample hint, or nil without
// one: by trace when the query relates spans across a trace, else by span.
func sampleFilter(query *traceql_ir.Query) sql.SQLCondition {
	return sampleOf(query, "")
}

// sampleOf is sampleFilter over columns with prefix.
func sampleOf(query *traceql_ir.Query, prefix string) sql.SQLCondition {
	f, ok := query.SampleFraction()
	if !ok {
		return nil
	}
	col := "span_id"
	if query.NeedsWholeTrace() {
		col = "trace_id"
	}
	return rawCond(fmt.Sprintf("cityHash64(%s%s) < %d", prefix, col, sampleThreshold(f)))
}

// SampleScale is the factor that scales a sampled volume up to the whole: 1/f
// for the query's sample hint f, or 1 without a hint or when its hash threshold
// is 0, which keeps no spans.
func SampleScale(query *traceql_ir.Query) float64 {
	f, ok := query.SampleFraction()
	if !ok || sampleThreshold(f) == 0 {
		return 1
	}
	return 1 / f
}

// sampleThreshold is f·2^64, the hash bound below which a fraction f of
// uniform 64-bit hashes falls.
func sampleThreshold(f float64) uint64 {
	return uint64(math.Ldexp(f, 64))
}

// sampled returns ctx with sample set as its operand sample, or ctx itself
// without one.
func sampled(ctx *shared.PlannerContext, sample sql.SQLCondition) *shared.PlannerContext {
	if sample == nil {
		return ctx
	}
	res := *ctx
	res.TracesSample = sample
	return &res
}

// metricsNestedSet lists the stored columns of the nested-set fields fn reads
// as its argument or by-labels, each once; none without fn.
func metricsNestedSet(fn *traceql_ir.MetricsFn) []nestedSetCol {
	if fn == nil {
		return nil
	}
	var cols []nestedSetCol
	for _, f := range append([]string{fn.Attr}, fn.By...) {
		if col, ok := nestedSetCols[f]; ok && !slices.Contains(cols, col) {
			cols = append(cols, col)
		}
	}
	return cols
}

// metricsSpansPlanner reads the traces rows of the spans of OnePass, or else
// of Result, an evaluated pipeline, as MetricsBuild reads, with the stored
// values of the NestedSet columns.
type metricsSpansPlanner struct {
	Result    shared.SQLRequestPlanner
	OnePass   *onePassRead
	Prefix    string
	NestedSet []nestedSetCol
}

func (m *metricsSpansPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	if m.OnePass != nil {
		return m.onePass(ctx)
	}
	withResult, withIds, err := resultSpanIds(ctx, m.Result, m.Prefix)
	if err != nil {
		return nil, err
	}
	spans := keepResultSpans(ctx, metricsTracesRead(ctx), withIds, "traces")
	if len(m.NestedSet) == 0 {
		return spans.With(withResult, withIds), nil
	}
	withSpans := sql.NewWith(spans, m.Prefix+"metrics_traces")
	s := withSpans.GetAlias()
	ns := joinNestedSet(ctx, m.NestedSet, traceIdsOf(withIds), sql.NewWithRef(withIds), s,
		m.Prefix+"metrics_nested_set", nestedSetCol.metrics)
	cols := columnsOf(s, "trace_id", "span_id", "timestamp_ns", "duration_ns", "name", "service_name")
	return sql.NewSelect().
		With(withResult, withIds, withSpans, ns.with).
		Select(append(cols, ns.cols...)...).
		From(sql.NewWithRef(withSpans)).
		Join(ns.join), nil
}

// keepResultSpans keeps the rows of sel, a read of the table aliased table,
// whose span is in ids, a WITH of (trace_id, span_id) rows. A semi join keeps
// each row once, as IN does, without checking the primary key against every
// pair: that check costs more than it saves once a query matches more than a
// few thousand spans.
func keepResultSpans(ctx *shared.PlannerContext, sel sql.ISelect, ids *sql.With, table string) sql.ISelect {
	join := "left semi"
	if ctx.IsCluster {
		join = "global left semi"
	}
	return sel.AddJoin(sql.NewJoin(join, sql.NewCol(sql.NewWithRef(ids), "result"),
		sameSpan("result.span_id", table+".span_id")))
}

// metricsTracesRead is the rows of the traces table that start in ctx's range,
// each stored row of a span counting on its own.
func metricsTracesRead(ctx *shared.PlannerContext) sql.ISelect {
	tsFrom, tsTo := timerange.SpanStart("traces.timestamp_ns", ctx.From.UnixNano(), ctx.To.UnixNano())
	return sql.NewSelect().
		Select(
			sql.NewSimpleCol("traces.trace_id", "trace_id"),
			sql.NewSimpleCol("traces.span_id", "span_id"),
			sql.NewSimpleCol("traces.timestamp_ns", "timestamp_ns"),
			sql.NewSimpleCol("traces.duration_ns", "duration_ns"),
			sql.NewSimpleCol("traces.name", "name"),
			sql.NewSimpleCol("traces.service_name", "service_name")).
		From(sql.NewSimpleCol(tracesTable(ctx), "traces")).
		AndWhere(tsFrom, tsTo)
}

// resultSpanIds evaluates result, a pipeline, and returns its span rows and
// their (trace_id, span_id) pairs.
func resultSpanIds(ctx *shared.PlannerContext, result shared.SQLRequestPlanner, prefix string) (
	withResult *sql.With, withIds *sql.With, err error) {
	main, err := result.Process(ctx)
	if err != nil {
		return nil, nil, err
	}
	withResult = sql.NewWith(main, prefix+"result_spans")
	ids := sql.NewSelect().
		Select(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")).
		From(sql.NewWithRef(withResult))
	return withResult, sql.NewWith(ids, prefix+"result_span_ids"), nil
}

// metricsPlanner builds a metrics query over the metrics spans, whose
// operand reads keep only Sample's rows when it is set.
type metricsPlanner struct {
	Spans  *metricsSpansPlanner
	Sample sql.SQLCondition
	Build  MetricsBuild
}

func (m *metricsPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	spans, err := m.Spans.Process(sampled(ctx, m.Sample))
	if err != nil {
		return nil, err
	}
	return m.Build(sql.NewWith(spans, "metrics_spans"))
}

// comparePlanner builds compare() over the baseline spans, taken over the
// baseline window, and the selection spans, nil for `{}`. Both keep only
// Sample's rows when it is set.
type comparePlanner struct {
	Baseline                 *metricsSpansPlanner
	Selection                *metricsSpansPlanner
	BaselineFrom, BaselineTo time.Time
	Sample                   sql.SQLCondition
	Build                    CompareBuild
}

func (c *comparePlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	ctx = sampled(ctx, c.Sample)
	baselineCtx := *ctx
	baselineCtx.From, baselineCtx.To = c.BaselineFrom, c.BaselineTo
	baseline, err := c.Baseline.Process(&baselineCtx)
	if err != nil {
		return nil, err
	}
	var selection *sql.With
	if c.Selection != nil {
		spans, err := c.Selection.Process(ctx)
		if err != nil {
			return nil, err
		}
		selection = sql.NewWith(spans, "selection_spans")
	}
	return c.Build(sql.NewWith(baseline, "baseline_spans"), selection)
}
