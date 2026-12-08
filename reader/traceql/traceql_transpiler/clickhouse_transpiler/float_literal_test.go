package clickhouse_transpiler

import (
	"strings"
	"testing"

	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// A float in an attribute comparison or a scalar filter reaches the SQL with
// every digit.
func TestFloatLiteralsKeepEveryDigit(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{`{.a > 0.0000001}`, "1e-07"},
		{`{.a = 123456789.123456789}`, "1.2345678912345679e+08"},
		{`{.b = "x"} | avg(.a) > 0.0000001`, "1e-07"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			req, err := planSearch(t, tc.query).Process(testPlannerContext(3))
			if err != nil {
				t.Fatal(err)
			}
			res, err := req.String(sql.DefaultCtx())
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(res, tc.want) {
				t.Errorf("no %s in:\n%s", tc.want, res)
			}
		})
	}
}
