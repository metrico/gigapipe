package clickhouse_transpiler

import (
	stdsql "database/sql"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// IdsStatement lists result spans by trace. Its rows start with trace_id and
// span_id[], which the next statement reads from the external table Table.
type IdsStatement struct {
	Table     string
	Statement shared.SQLRequestPlanner
}

// ReadIds runs s and returns its external table. scan reads a row's trace id,
// span ids and any further columns.
func ReadIds(ctx *shared.PlannerContext, s IdsStatement,
	scan func(*stdsql.Rows) (traceId string, spanIds []string, err error)) (*ext.Table, error) {
	table, err := ext.NewTable(s.Table,
		ext.Column("trace_id", "FixedString(16)"),
		ext.Column("span_id", "Array(FixedString(8))"))
	if err != nil {
		return nil, err
	}
	err = queryRows(ctx, s.Statement, func(rows *stdsql.Rows) error {
		traceId, spanIds, err := scan(rows)
		if err != nil {
			return err
		}
		return table.Append(traceId, spanIds)
	})
	if err != nil {
		return nil, err
	}
	return table, nil
}

// QueryOverIds runs statement with the external table ids, or alone when ids
// is nil, passing each row to scan.
func QueryOverIds(ctx *shared.PlannerContext, statement shared.SQLRequestPlanner, ids *ext.Table,
	scan func(*stdsql.Rows) error) error {
	if ids == nil {
		return queryRows(ctx, statement, scan)
	}
	return queryRows(WithIds(ctx, ids), statement, scan)
}

// WithIds is ctx with the external table ids sent along with its queries.
func WithIds(ctx *shared.PlannerContext, ids *ext.Table) *shared.PlannerContext {
	idsCtx := *ctx
	idsCtx.Ctx = clickhouse.Context(ctx.Ctx, clickhouse.WithExternalTable(ids))
	return &idsCtx
}

// queryRows runs statement, passing each row to scan.
func queryRows(ctx *shared.PlannerContext, statement shared.SQLRequestPlanner, scan func(*stdsql.Rows) error) error {
	req, err := statement.Process(ctx)
	if err != nil {
		return err
	}
	str, err := req.String(sql.DefaultCtx())
	if err != nil {
		return err
	}
	rows, err := ctx.CHDb.QueryCtx(ctx.Ctx, str)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// idsTablePlanner reads the ids table Table.
type idsTablePlanner struct {
	Table string
}

func (i idsTablePlanner) Process(*shared.PlannerContext) (sql.ISelect, error) {
	return readIdsTable(i.Table), nil
}

// readIdsTable selects the trace and span ids of an external ids table.
func readIdsTable(table string) sql.ISelect {
	return sql.NewSelect().
		Select(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")).
		From(sql.NewRawObject(table))
}
