package clickhouse_transpiler

import (
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// SelectValuesPlanner reads the values of attribute Key of the spans in the
// external ids table Ids, or of the result spans of Result when Ids is empty.
type SelectValuesPlanner struct {
	Ids string
	// Result, when Ids is empty, is the spanset read in the same statement.
	Result shared.SQLRequestPlanner
	Key    string
}

func (s *SelectValuesPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	return selectAttrsOf(ctx, s.Ids, s.Result, "val", sql.Eq(sql.NewRawObject("traces_idx.key"), sql.NewStringVal(s.Key)))
}
