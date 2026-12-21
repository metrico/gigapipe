package clickhouse_planner

import (
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	dbversion "github.com/metrico/qryn/v5/reader/utils/dbVersion"
)

func servesRate(versionInfo dbversion.VersionInfo) bool {
	ctx := &shared.PlannerContext{
		Grid:        &shared.EvalGrid{FirstNs: 1_700_000_010 * int64(time.Second), StepNs: int64(time.Minute), Points: 60},
		VersionInfo: versionInfo,
	}
	return metrics15sServes(ctx, time.Minute, 0)
}

// The route depends only on the rollup table's capability; a settings row named
// metrics_15s has no effect.
func TestLogRollupServesRateWhateverTheSettings(t *testing.T) {
	for name, v := range map[string]dbversion.VersionInfo{
		"no settings row":     {dbversion.CapMetrics15s: 0},
		"far-future settings": {dbversion.CapMetrics15s: 0, "metrics_15s": 4102444800},
		"recent settings row": {dbversion.CapMetrics15s: 0, "metrics_15s": 1_700_001_000},
	} {
		if !servesRate(v) {
			t.Errorf("%s: rate does not read the log rollup", name)
		}
	}
}

func TestRateReadsRawLogRowsWithoutTheRollupTable(t *testing.T) {
	if servesRate(dbversion.VersionInfo{}) {
		t.Error("rate reads the log rollup without the table")
	}
}
