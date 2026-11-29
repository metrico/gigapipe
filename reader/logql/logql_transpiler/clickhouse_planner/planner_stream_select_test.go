package clickhouse_planner

import (
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
)

func TestStreamSelectPlannerEmptyMatchers(t *testing.T) {
	ensureConfig()
	from := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	to := time.Date(2026, 3, 11, 2, 0, 0, 0, time.UTC)

	tests := []struct {
		name       string
		labelNames []string
		ops        []string
		values     []string
		wantLabels []string
	}{
		{
			name:       "empty eq matcher at last position",
			labelNames: []string{"__name__", "env"},
			ops:        []string{"=", "="},
			values:     []string{"m", ""},
			wantLabels: []string{"__name__"},
		},
		{
			name:       "empty regex matcher at last position",
			labelNames: []string{"__name__", "env"},
			ops:        []string{"=", "=~"},
			values:     []string{"m", ""},
			wantLabels: []string{"__name__"},
		},
		{
			name:       "empty matcher in middle position",
			labelNames: []string{"__name__", "env", "job"},
			ops:        []string{"=", "=", "="},
			values:     []string{"m", "", "api"},
			wantLabels: []string{"__name__", "job"},
		},
		{
			name:       "empty matcher before wildcard regex",
			labelNames: []string{"__name__", "env", "region"},
			ops:        []string{"=", "=", "=~"},
			values:     []string{"m", "", ".*"},
			wantLabels: []string{"__name__"},
		},
		{
			name:       "wildcard regex before empty matcher",
			labelNames: []string{"__name__", "region", "env"},
			ops:        []string{"=", "=~", "="},
			values:     []string{"m", ".*", ""},
			wantLabels: []string{"__name__"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &shared.PlannerContext{
				From:                   from,
				To:                     to,
				TimeSeriesGinTableName: "time_series_gin",
			}
			planner := &StreamSelectPlanner{
				LabelNames: append([]string(nil), tt.labelNames...),
				Ops:        append([]string(nil), tt.ops...),
				Values:     append([]string(nil), tt.values...),
			}
			sel, err := planner.Process(ctx)
			if err != nil {
				t.Fatalf("Process() unexpected error: %v", err)
			}
			if sel == nil {
				t.Fatal("Process() returned nil select")
			}
			if len(planner.LabelNames) != len(tt.wantLabels) {
				t.Fatalf("remaining LabelNames = %v, want %v", planner.LabelNames, tt.wantLabels)
			}
			for i := range tt.wantLabels {
				if planner.LabelNames[i] != tt.wantLabels[i] {
					t.Errorf("LabelNames[%d] = %q, want %q", i, planner.LabelNames[i], tt.wantLabels[i])
				}
			}
		})
	}
}
