package plugins

import (
	"context"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/model"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
	"github.com/prometheus/prometheus/model/labels"
)

// TracesDataPlugin replaces a search's data statement. main lists the result's
// trace_id and span_id[]; the plugin returns the columns of TracesDataPlanner.
type TracesDataPlugin func(main shared.SQLRequestPlanner) shared.SQLRequestPlanner

var traceDataPlugin *TracesDataPlugin

func RegisterTracesDataPlugin(plugin TracesDataPlugin) {
	traceDataPlugin = &plugin
}

func GetTracesDataPlugin() *TracesDataPlugin {
	return traceDataPlugin
}

// AttrlessConditionPlannerPlugin and InitIndexPlannerPlugin replace only the
// selector reads in attrless.go and init.go. all_spans.go, field_filter.go,
// the treeNodes ancestry read and selectAttrs read the tables directly, so these
// hooks don't scope the rows of those reads. An AttrlessConditionPlannerPlugin
// reads only the traces of ctx.TracesCandidates.
type AttrlessConditionPlannerPlugin func() shared.SQLRequestPlanner

var attrlessConditionPlannerPlugin *AttrlessConditionPlannerPlugin

func RegisterAttrlessConditionPlannerPlugin(plugin AttrlessConditionPlannerPlugin) {
	attrlessConditionPlannerPlugin = &plugin
}

func GetAttrlessConditionPlannerPlugin() *AttrlessConditionPlannerPlugin {
	return attrlessConditionPlannerPlugin
}

type GetTracesQueryPlugin func(ctx context.Context, idx any, limit int, fromNS int64, toNS int64,
	distributed bool, minDurationNS int64, maxDurationNS int64) (sql.ISelect, error)

var getTracesQueryPlugin *GetTracesQueryPlugin

func RegisterGetTracesQueryPlugin(plugin GetTracesQueryPlugin) {
	getTracesQueryPlugin = &plugin
}

func GetGetTracesQueryPlugin() *GetTracesQueryPlugin {
	return getTracesQueryPlugin
}

// MetricLabelsGetterPlugin selects the label sets of the series a PromQL selector reads.
// Rows: fingerprint UInt64, label_set Map(String, String). Samples are read for the
// fingerprints the series index selects.
type MetricLabelsGetterPlugin interface {
	GetMetricLabelsQuery(ctx context.Context, conn *model.DataDatabasesMap,
		matchers []*labels.Matcher, from time.Time, to time.Time) string
}

var metricLabelsGetterPlugin *MetricLabelsGetterPlugin

func RegisterMetricLabelsGetterPlugin(plugin MetricLabelsGetterPlugin) {
	metricLabelsGetterPlugin = &plugin
}

func GetMetricLabelsGetterPlugin() *MetricLabelsGetterPlugin {
	return metricLabelsGetterPlugin
}

// InitIndexPlannerPlugin: see AttrlessConditionPlannerPlugin for the reads it doesn't cover.
type InitIndexPlannerPlugin func() shared.SQLRequestPlanner

var initIndexPlannerPlugin *InitIndexPlannerPlugin

func RegisterInitIndexPlannerPlugin(plugin InitIndexPlannerPlugin) {
	initIndexPlannerPlugin = &plugin
}

func GetInitIndexPlannerPlugin() *InitIndexPlannerPlugin {
	return initIndexPlannerPlugin
}
