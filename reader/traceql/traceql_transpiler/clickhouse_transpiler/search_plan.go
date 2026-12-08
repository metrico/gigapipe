package clickhouse_transpiler

import "github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"

// SearchPlan is a search in two statements: Ids lists the newest traces with
// their spansets, and Data reads the traces and spans in Ids' table.
type SearchPlan struct {
	Ids  IdsStatement
	Data shared.SQLRequestPlanner
}
