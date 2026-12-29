package maintenance

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/metrico/qryn/v5/ctrl/qryn/sql"
)

// releaseLogScriptSHA256 is the sha256 of the released log.sql.
const releaseLogScriptSHA256 = "489cbd8c672011bb02ff97aa84459bca4e4cdd25516bf425d493b541115f6831"

func TestLogScriptMatchesRelease(t *testing.T) {
	sum := sha256.Sum256([]byte(sql.LogScript))
	if got := hex.EncodeToString(sum[:]); got != releaseLogScriptSHA256 {
		t.Errorf("log.sql differs from the released script: sha256 %s", got)
	}
}

// TestLogRollupViewTakesAllRows checks that metrics_15s_mv aggregates every row type.
func TestLogRollupViewTakesAllRows(t *testing.T) {
	scripts, err := renderScripts(sql.LogScript, migrationEnv("cloki", "", false, 7, "", "", false))
	if err != nil {
		t.Fatal(err)
	}
	lastQuery := ""
	for _, s := range scripts {
		if strings.Contains(s, "type != 2") {
			t.Errorf("a statement filters rows by type:\n%s", s)
		}
		if strings.HasPrefix(s, "CREATE MATERIALIZED VIEW IF NOT EXISTS cloki.metrics_15s_mv ") ||
			strings.HasPrefix(s, "ALTER TABLE cloki.metrics_15s_mv ") && strings.Contains(s, "MODIFY QUERY") {
			lastQuery = s
		}
	}
	if lastQuery == "" {
		t.Fatal("no statement creates metrics_15s_mv")
	}
	if strings.Contains(lastQuery, "WHERE") {
		t.Errorf("the metrics_15s_mv query has a WHERE clause:\n%s", lastQuery)
	}
}
