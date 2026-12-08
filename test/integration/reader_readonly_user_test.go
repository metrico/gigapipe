//go:build integration

package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// A reader whose ClickHouse user has readonly=1 passes its health check, over
// the native protocol and over HTTP. Over HTTP the check is a query, and a
// readonly=1 user can't change query settings: a check that set one failed
// every time, and the watchdog stopped the reader.
//
// The watchdog checks every 5 seconds, but the registry counts as checked for
// its first 30 seconds: the first check that reaches ClickHouse is the
// seventh, about 35 seconds after start.
func TestReaderHealthCheckAsReadonlyUser(t *testing.T) {
	for _, proto := range []struct{ name, env, port string }{
		{"native", "", envOr("CLICKHOUSE_PORT", "9000")},
		{"http", "CLICKHOUSE_PROTO=http", envOr("CLICKHOUSE_HTTP_PORT", "8123")},
	} {
		t.Run(proto.name, func(t *testing.T) {
			t.Parallel()
			db := freshDatabase(t, "readonly_reader")
			runGigapipe(t, processEnv(db, "MODE=init_only"), 2*time.Minute)

			user := fmt.Sprintf("readonly_reader_%d", time.Now().UnixNano())
			clickhouseQuery(t, "CREATE USER "+user+" IDENTIFIED WITH no_password SETTINGS readonly = 1")
			t.Cleanup(func() { clickhouseQuery(t, "DROP USER IF EXISTS "+user) })
			clickhouseQuery(t, "GRANT SELECT ON "+db+".* TO "+user)

			env := append(processEnv(db, "MODE=reader", "CLICKHOUSE_AUTH="+user+":"), "CLICKHOUSE_PORT="+proto.port)
			if proto.env != "" {
				env = append(env, proto.env)
			}
			_, output := startGigapipeWithOutput(t, env)

			deadline := time.Now().Add(60 * time.Second)
			for strings.Count(output.String(), "WATCHDOG CHECK OK") < 7 {
				if strings.Contains(output.String(), "database not responding") {
					t.Fatalf("health check failed; output:\n%s", output.String())
				}
				if time.Now().After(deadline) {
					t.Fatalf("no health check reached ClickHouse after 60s; output:\n%s", output.String())
				}
				time.Sleep(250 * time.Millisecond)
			}
		})
	}
}
