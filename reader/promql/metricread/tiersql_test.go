package metricread

import (
	"strings"
	"testing"
)

// rowsOf returns the rows CTE of a pushdown's SQL.
func rowsOf(t *testing.T, sql string) string {
	t.Helper()
	i := strings.Index(sql, "rows AS (")
	j := strings.Index(sql, ") SELECT fingerprint, ")
	if i < 0 || j < 0 {
		t.Fatalf("no rows CTE in %s", sql)
	}
	return sql[i+len("rows AS (") : j]
}
