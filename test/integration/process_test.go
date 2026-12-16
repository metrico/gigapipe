//go:build integration

// Helpers for the integration tests that start their own gigapipe process
// against the ClickHouse the stack uses, each with a database of its own.
//
//	GIGAPIPE_BIN          gigapipe binary (default: the one `make build` writes)
//	CLICKHOUSE_SERVER     ClickHouse host for that process (default localhost)
//	CLICKHOUSE_PORT       ClickHouse native port (default 9000)
//	CLICKHOUSE_HTTP_URL   ClickHouse HTTP interface the tests query (default http://localhost:8123)

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// gigapipeBinary returns the binary to start, failing with a hint when it has
// not been built.
func gigapipeBinary(t *testing.T) string {
	t.Helper()
	bin := envOr("GIGAPIPE_BIN", filepath.Join("..", "..", "gigapipe"))
	abs, err := filepath.Abs(bin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("gigapipe binary %s not found (run `make build` at the repository root, or set GIGAPIPE_BIN): %v", abs, err)
	}
	return abs
}

// processEnv is the environment of a gigapipe process using database db.
func processEnv(db string, extra ...string) []string {
	return append([]string{
		// gigapipe listens on all interfaces by default, and these processes
		// run without authentication: keep them on this machine.
		"HOST=127.0.0.1",
		"CLICKHOUSE_SERVER=" + envOr("CLICKHOUSE_SERVER", "localhost"),
		"CLICKHOUSE_PORT=" + envOr("CLICKHOUSE_PORT", "9000"),
		"CLICKHOUSE_DB=" + db,
		"BULK_MAX_AGE_MS=100",
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
	}, extra...)
}

// syncBuffer collects a process's output; the process writes it while the
// test may read it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// runGigapipe runs gigapipe to completion, as with MODE=init_only, and returns
// its output. It fails the test if gigapipe exits with an error or runs
// longer than timeout.
func runGigapipe(t *testing.T, env []string, timeout time.Duration) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, gigapipeBinary(t))
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("gigapipe still running after %v; output:\n%s", timeout, out)
	}
	if err != nil {
		t.Fatalf("gigapipe: %v; output:\n%s", err, out)
	}
	return string(out)
}

// startGigapipe starts gigapipe on a free port and waits until it answers. It
// stops the process when the test ends and prints its output if the test
// failed. It returns the base URL.
//
// The port is found by binding to port 0 and releasing it, so another process
// can take it before gigapipe binds it. When gigapipe exits because the port
// is in use, it is started again on another port; any other early exit fails
// the test.
func startGigapipe(t *testing.T, env []string) string {
	t.Helper()
	base, _ := startGigapipeWithOutput(t, env)
	return base
}

// startGigapipeWithOutput is startGigapipe that also returns the process's
// output, which keeps growing while it runs.
func startGigapipeWithOutput(t *testing.T, env []string) (string, *syncBuffer) {
	t.Helper()
	for attempt := 1; ; attempt++ {
		base, output, inUse := tryStartGigapipe(t, env)
		if !inUse {
			return base, output
		}
		if attempt == 3 {
			t.Fatal("gigapipe could not bind a free port in 3 attempts")
		}
	}
}

// tryStartGigapipe starts gigapipe once. It returns inUse when gigapipe
// exited because its port was taken.
func tryStartGigapipe(t *testing.T, env []string) (base string, output *syncBuffer, inUse bool) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	output = &syncBuffer{}
	cmd := exec.Command(gigapipeBinary(t))
	cmd.Env = append(env, "PORT="+strconv.Itoa(port))
	cmd.Stdout = output
	cmd.Stderr = output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	stop := func() {
		_ = cmd.Process.Kill()
		<-exited
	}

	base = fmt.Sprintf("http://127.0.0.1:%d", port)
	deadline := time.Now().Add(60 * time.Second)
	for {
		select {
		case <-exited:
			if strings.Contains(output.String(), "address already in use") {
				return "", nil, true
			}
			t.Fatalf("gigapipe on port %d exited during startup; output:\n%s", port, output.String())
		default:
		}
		resp, err := http.Get(base + "/api/v1/status/buildinfo")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				t.Cleanup(func() {
					stop()
					if t.Failed() {
						t.Logf("gigapipe output:\n%s", output.String())
					}
				})
				return base, output, false
			}
		}
		if time.Now().After(deadline) {
			stop()
			t.Fatalf("gigapipe on port %d not ready after 60s; output:\n%s", port, output.String())
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// clickhouseQuery runs a query on the ClickHouse HTTP interface and returns
// the body.
func clickhouseQuery(t *testing.T, query string) string {
	t.Helper()
	return clickhouseQueryAt(t, envOr("CLICKHOUSE_HTTP_URL", "http://localhost:8123"), query)
}

// clickhouseQueryAt runs a query on the ClickHouse HTTP interface at endpoint
// and returns the body.
func clickhouseQueryAt(t *testing.T, endpoint, query string) string {
	t.Helper()
	resp, err := http.Post(endpoint+"/?"+url.Values{"query": {query}}.Encode(), "text/plain", nil)
	if err != nil {
		t.Fatalf("ClickHouse %s: %v", endpoint, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ClickHouse query %q: status %d, body %q", query, resp.StatusCode, body)
	}
	return string(body)
}

var uniqueNames atomic.Int64

// uniqueName returns prefix followed by the time and a counter. The time keeps
// names apart across runs; the counter keeps them apart within one, where two
// parallel tests can read the same time (on macOS it only changes every
// microsecond).
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s_%d_%d", prefix, time.Now().UnixNano(), uniqueNames.Add(1))
}

// freshDatabase returns the name of a database no other test uses, dropped
// when the test ends. gigapipe creates it on startup.
func freshDatabase(t *testing.T, prefix string) string {
	t.Helper()
	db := uniqueName(prefix)
	t.Cleanup(func() { clickhouseQuery(t, "DROP DATABASE IF EXISTS "+db) })
	return db
}

// databaseTables lists the tables and views of a database, sorted.
func databaseTables(t *testing.T, db string) []string {
	t.Helper()
	return databaseTablesAt(t, envOr("CLICKHOUSE_HTTP_URL", "http://localhost:8123"), db)
}

// tableDefinitionsAt returns the CREATE statement of every table and view of
// a database on the ClickHouse HTTP interface at endpoint, by name.
func tableDefinitionsAt(t *testing.T, endpoint, db string) map[string]string {
	t.Helper()
	out := clickhouseQueryAt(t, endpoint, fmt.Sprintf("SELECT name, create_table_query FROM system.tables WHERE database = '%s' FORMAT JSONEachRow", db))
	defs := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		if line == "" {
			continue
		}
		var row struct {
			Name   string `json:"name"`
			Create string `json:"create_table_query"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("ClickHouse row %q: %v", line, err)
		}
		defs[row.Name] = row.Create
	}
	return defs
}

// assertSameDefinitions reports every table or view whose CREATE statement
// differs between two runs of the migrations.
func assertSameDefinitions(t *testing.T, where string, before, after map[string]string) {
	t.Helper()
	if before == nil {
		t.Fatalf("%s: no definitions from the first run to compare with", where)
	}
	for name, def := range after {
		if before[name] != def {
			t.Errorf("%s: %s changed:\n before %s\n  after %s", where, name, before[name], def)
		}
	}
	for name := range before {
		if _, ok := after[name]; !ok {
			t.Errorf("%s: %s is gone", where, name)
		}
	}
}

// databaseTablesAt lists the tables and views of a database on the ClickHouse
// HTTP interface at endpoint, sorted.
func databaseTablesAt(t *testing.T, endpoint, db string) []string {
	t.Helper()
	out := clickhouseQueryAt(t, endpoint, fmt.Sprintf("SELECT name FROM system.tables WHERE database = '%s' ORDER BY name", db))
	return strings.Fields(out)
}
