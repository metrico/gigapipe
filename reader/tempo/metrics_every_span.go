package tempo

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	ct "github.com/metrico/qryn/v5/reader/traceql/traceql_transpiler/clickhouse_transpiler"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// RangeSeries is req's range statement under plan, and sets labels to the
// statement's by-labels in column order when it runs. A lone `{}` reads the rows.
func RangeSeries(plan *ct.MetricsPlan, req MetricsRequest, labels *[]string) (shared.SQLRequestPlanner, error) {
	if !plan.EverySpan() {
		return plan.Metrics, nil
	}
	return plan.OverRows(func(read ct.SpanRead, cluster bool) (sql.ISelect, error) {
		r := req
		r.Read, r.GlobalAttrsJoin = read, cluster
		query, resolved, err := BuildMetricsRangeQuery(&r)
		*labels = resolved
		return query, err
	}), nil
}

// InstantSeries is req's instant statement under plan; its window is its one bucket.
func InstantSeries(plan *ct.MetricsPlan, req MetricsRequest, labels *[]string) (shared.SQLRequestPlanner, error) {
	if !plan.EverySpan() {
		return plan.Metrics, nil
	}
	return plan.OverRows(func(read ct.SpanRead, cluster bool) (sql.ISelect, error) {
		r := req
		r.Read, r.GlobalAttrsJoin = read, cluster
		query, resolved, err := BuildMetricsInstantQuery(&r)
		*labels = resolved
		return query, err
	}), nil
}

// HistogramRange is req's histogram statement under plan.
func HistogramRange(plan *ct.MetricsPlan, req MetricsRequest) (shared.SQLRequestPlanner, error) {
	if !plan.EverySpan() {
		return plan.Metrics, nil
	}
	req.By = nil
	return plan.OverRows(func(read ct.SpanRead, _ bool) (sql.ISelect, error) {
		r := req
		r.Read = read
		return BuildHistogramRangeQuery(&r)
	}), nil
}

// GenericExemplars is the statement of req's exemplars under plan. A lone `{}`
// picks a span per group from the rows.
func GenericExemplars(plan *ct.MetricsPlan, req MetricsRequest, labels *[]string) (shared.SQLRequestPlanner, error) {
	if !plan.EverySpan() {
		return plan.Over(func(spans *sql.With) (sql.ISelect, error) {
			r := req
			r.Spans = spans
			query, resolved, err := BuildGenericExemplarsQuery(&r)
			*labels = resolved
			return query, err
		})
	}
	return plan.OverRows(func(read ct.SpanRead, cluster bool) (sql.ISelect, error) {
		r := req
		r.Read, r.GlobalAttrsJoin = read, cluster
		query, resolved, err := BuildGenericExemplarsQuery(&r)
		*labels = resolved
		return query, err
	}), nil
}

// HistogramExemplars is the statement of req's histogram exemplars under plan.
func HistogramExemplars(plan *ct.MetricsPlan, req MetricsRequest) (shared.SQLRequestPlanner, error) {
	if plan.EverySpan() {
		return plan.OverRows(func(read ct.SpanRead, _ bool) (sql.ISelect, error) {
			r := req
			r.Read = read
			return BuildHistogramExemplarsQuery(&r)
		}), nil
	}
	return plan.Over(func(spans *sql.With) (sql.ISelect, error) {
		r := req
		r.Spans = spans
		return BuildHistogramExemplarsQuery(&r)
	})
}
