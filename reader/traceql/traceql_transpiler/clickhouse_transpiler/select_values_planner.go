package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// SelectValuesPlanner reads the values of attribute Key of the spans in the
// external ids table Ids.
type SelectValuesPlanner struct {
	Ids string
	Key string
}

func (s *SelectValuesPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	return selectAttrs(ctx, s.Ids, "val", sql.Eq(sql.NewRawObject("traces_idx.key"), sql.NewStringVal(s.Key))), nil
}
