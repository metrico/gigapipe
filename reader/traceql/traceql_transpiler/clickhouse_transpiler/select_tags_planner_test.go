package clickhouse_transpiler

import (
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// TestFilteredTagsAndValuesAreDistinct: the tag and value autocomplete of a
// filter query groups only by the key or val it selects, single node and on a
// cluster.
func TestFilteredTagsAndValuesAreDistinct(t *testing.T) {
	ctx := &shared.PlannerContext{
		From:                 time.Unix(1700000000, 0),
		To:                   time.Unix(1700003600, 0),
		Limit:                100,
		TracesAttrsDistTable: "tempo_traces_attrs_gin",
	}
	result := &RowAttrsPlanner{Col: "key"}
	planners := map[string]shared.SQLRequestPlanner{
		"key": &resultAttrsPlanner{Result: result, Col: "key"},
		"val": &resultAttrsPlanner{Result: result, Col: "val",
			Where: []sql.SQLCondition{sql.Eq(sql.NewRawObject("key"), sql.NewStringVal("service.name"))}},
	}
	for _, cluster := range []bool{false, true} {
		ctx.IsCluster, ctx.ClusterName = cluster, "c"
		for name, p := range planners {
			sel, err := p.Process(ctx)
			if err != nil {
				t.Fatal(err)
			}
			q, err := sel.String(sql.DefaultCtx())
			if err != nil {
				t.Fatal(err)
			}
			if len(sel.GetGroupBy()) != 1 || !strings.Contains(q, "GROUP BY "+name) {
				t.Errorf("cluster %v: want GROUP BY %s only, got %s", cluster, name, q)
			}
			if !strings.Contains(q, "result_span_ids") {
				t.Errorf("cluster %v: %s: want a read over the result spans, got %s", cluster, name, q)
			}
		}
	}
}
