package logql_transpiler

import (
	"strings"
	"testing"
)

// A float in a metric comparison or a stream label filter reaches the SQL with
// every digit.
func TestFloatLiteralsKeepEveryDigit(t *testing.T) {
	req := instantReq(pinD0.Add(12 * 3600e9))
	for _, tc := range []struct{ query, want string }{
		{`count_over_time({job="a"} [5m]) > 0.0000001`, "1e-07"},
		{`{job="a"} | latency > 0.0000005`, "5e-07"},
		{`count_over_time({job="a"} [5m]) > 123456789.123456789`, "1.2345678912345679e+08"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			sql := strings.Join(runRequest(t, tc.query, req, nil).sql, "\n")
			if !strings.Contains(sql, tc.want) {
				t.Errorf("no %s in:\n%s", tc.want, sql)
			}
		})
	}
}
