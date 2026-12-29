package maintenance

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/metrico/qryn/v5/ctrl/logger"
	"github.com/metrico/qryn/v5/shared/distconfig"
)

// metrics15sMVBody is the materialized view feeding metrics_15s with every row type.
// StartCount holds metrics15sStartCountCol when metrics_15s has that column.
const metrics15sMVBody = `CREATE MATERIALIZED VIEW IF NOT EXISTS {{.DB}}.metrics_15s_mv {{.OnCluster}} TO metrics_15s
AS SELECT
    fingerprint,
    intDiv(samples.timestamp_ns, 15000000000) * 15000000000 as timestamp_ns,
    argMaxState(value, samples.timestamp_ns) as last,
    maxSimpleState(value) as max,
    minSimpleState(value) as min,
    countState() as count,
    sumSimpleState(value) as sum,
    sumSimpleState(length(string)) as bytes,{{.StartCount}}
    type
FROM samples_v3 as samples
GROUP BY fingerprint, timestamp_ns, type`

// metrics15sStartCountCol counts the lines exactly on the cell start.
const metrics15sStartCountCol = `
    sumSimpleState(toUInt64(samples.timestamp_ns % 15000000000 = 0)) as start_count,`

// metrics15sEnv is the template env of the MV statements.
func metrics15sEnv(dbname, clusterName string) map[string]string {
	env := map[string]string{"DB": dbname, "OnCluster": " ", "StartCount": ""}
	if clusterName != "" {
		env["OnCluster"] = "ON CLUSTER `" + clusterName + "`"
	}
	return env
}

// RecoverMetrics15sMV leaves one MV feeding metrics_15s after an interrupted
// swap: a lone metrics_15s_mv_bak is renamed to metrics_15s_mv, a second one
// is dropped, and with neither, the MV is created from metrics15sMVBody once
// metrics_15s has the type column.
func RecoverMetrics15sMV(db clickhouse.Conn, dbname string, clusterName string,
	distributed bool, lg logger.ILogger) error {
	exists, err := tableExists(db, "metrics_15s")
	if err != nil || !exists {
		return err
	}
	mv, err := tableExists(db, "metrics_15s_mv")
	if err != nil {
		return err
	}
	bak, err := tableExists(db, "metrics_15s_mv_bak")
	if err != nil {
		return err
	}
	env := metrics15sEnv(dbname, clusterName)
	exec := getDBExec(db, env, lg)
	switch {
	case mv && bak:
		lg.Info("metrics_15s: dropping the second MV, metrics_15s_mv_bak")
		return exec(`DROP TABLE IF EXISTS {{.DB}}.metrics_15s_mv_bak {{.OnCluster}}`)
	case bak:
		lg.Info("metrics_15s: renaming metrics_15s_mv_bak to metrics_15s_mv")
		return exec(`RENAME TABLE {{.DB}}.metrics_15s_mv_bak TO metrics_15s_mv {{.OnCluster}}`)
	case !mv:
		// Without type, the MV is still the log scripts' to create.
		hasType, err := metrics15sHasColumn(db, dbname, "type")
		if err != nil || !hasType {
			return err
		}
		lg.Info("metrics_15s: creating the missing MV")
		if err := metrics15sEnvStartCount(db, dbname, env); err != nil {
			return err
		}
		return exec(metrics15sMVBody)
	}
	return nil
}

// metrics15sEnvStartCount fills env's StartCount token while metrics_15s has
// the start_count column.
func metrics15sEnvStartCount(db clickhouse.Conn, dbname string, env map[string]string) error {
	hasColumn, err := metrics15sHasColumn(db, dbname, "start_count")
	if hasColumn {
		env["StartCount"] = metrics15sStartCountCol
	}
	return err
}

// swapMetrics15sMV replaces the MV with metrics15sMVBody via rename: the old
// MV keeps aggregating until the new one exists, so overlapping inserts are
// double-counted rather than lost.
func swapMetrics15sMV(db clickhouse.Conn, dbname string, clusterName string, lg logger.ILogger) error {
	if err := RecoverMetrics15sMV(db, dbname, clusterName, clusterName != "", lg); err != nil {
		return err
	}
	env := metrics15sEnv(dbname, clusterName)
	if err := metrics15sEnvStartCount(db, dbname, env); err != nil {
		return err
	}
	exec := getDBExec(db, env, lg)
	if err := exec(`RENAME TABLE {{.DB}}.metrics_15s_mv TO metrics_15s_mv_bak {{.OnCluster}}`); err != nil {
		return err
	}
	if err := exec(metrics15sMVBody); err != nil {
		return err
	}
	return exec(`DROP TABLE IF EXISTS {{.DB}}.metrics_15s_mv_bak {{.OnCluster}}`)
}

// metrics15sMVCreate returns the local node's metrics_15s_mv definition, or
// "" when there is none.
func metrics15sMVCreate(db clickhouse.Conn, dbname string) (string, error) {
	rows, err := db.Query(context.Background(),
		"SELECT create_table_query FROM system.tables WHERE database = $1 AND name = 'metrics_15s_mv'",
		dbname)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var create string
	for rows.Next() {
		if err := rows.Scan(&create); err != nil {
			return "", err
		}
	}
	return create, rows.Err()
}

// metrics15sStartCountMarker is the 'update' setting holding the unix time of
// the first cell whose start_count the MV fills on every node; readers load it
// as dbversion.MarkerMetrics15sStartCount.
const metrics15sStartCountMarker = "metrics_15s_start_count"

// metrics15sCellNs is the width of a metrics_15s cell.
const metrics15sCellNs = int64(15 * time.Second)

// startCountMargin puts the start_count cutoff this far past the newest
// stored cell and the server clock.
const startCountMargin = time.Minute

// RecordMetrics15sStartCount records startCountCutoff once metrics_15s has the
// column and keeps it; a missing MV, or one without start_count, is swapped for
// metrics15sMVBody and gets newestCellCutoff. A cutoff not readable off every
// shard waits for the next run.
func RecordMetrics15sStartCount(db clickhouse.Conn, dbname string, clusterName string,
	distributed bool, lg logger.ILogger) error {
	hasColumn, err := metrics15sHasColumn(db, dbname, "start_count")
	if err != nil || !hasColumn {
		return err
	}
	create, err := metrics15sMVCreate(db, dbname)
	if err != nil {
		return err
	}
	var cutoff int64
	if !strings.Contains(create, "start_count") {
		lg.Info("metrics_15s: the MV lacks start_count, swapping it")
		if err := clearSetting(db, "update", metrics15sStartCountMarker); err != nil {
			return err
		}
		if err := swapMetrics15sMV(db, dbname, clusterName, lg); err != nil {
			return err
		}
		cutoff, err = newestCellCutoff(db, distributed)
	} else {
		var recorded string
		if recorded, err = getSetting(db, distributed, "update", metrics15sStartCountMarker); err != nil || recorded != "" {
			return err
		}
		cutoff, err = startCountCutoff(db, distributed)
	}
	if err != nil {
		lg.Error("metrics_15s: start_count cutoff deferred: ", err.Error())
		return nil
	}
	lg.Info(fmt.Sprintf("metrics_15s: start_count from %s", time.Unix(0, cutoff).UTC().Format(time.RFC3339)))
	return putSetting(db, "update", metrics15sStartCountMarker, strconv.FormatInt(cutoff/1000000000, 10))
}

// metrics15sTable is the metrics_15s table read across every shard.
func metrics15sTable(distributed bool) string {
	if distributed {
		return "metrics_15s" + distconfig.Suffix()
	}
	return "metrics_15s"
}

// startCountCutoff is 0 while metrics_15s holds no row, newestCellCutoff
// otherwise.
func startCountCutoff(db clickhouse.Conn, distributed bool) (int64, error) {
	var rows uint64
	if err := db.QueryRow(context.Background(), fmt.Sprintf(
		"SELECT count() FROM %s SETTINGS skip_unavailable_shards = 0", metrics15sTable(distributed))).Scan(&rows); err != nil {
		return 0, err
	}
	if rows == 0 {
		return 0, nil
	}
	return newestCellCutoff(db, distributed)
}

// newestCellCutoff is the cell boundary startCountMargin past the later of the
// newest cell and the server clock, read off every shard.
func newestCellCutoff(db clickhouse.Conn, distributed bool) (int64, error) {
	var newest, now int64
	// The newest cell is taken among those from a day before the clock on.
	if err := db.QueryRow(context.Background(), fmt.Sprintf(
		"SELECT max(timestamp_ns), toUnixTimestamp64Nano(now64(9)) FROM %s "+
			"WHERE timestamp_ns >= toUnixTimestamp64Nano(now64(9)) - %d SETTINGS skip_unavailable_shards = 0",
		metrics15sTable(distributed), (24*time.Hour).Nanoseconds())).Scan(&newest, &now); err != nil {
		return 0, err
	}
	return (max(newest, now)+startCountMargin.Nanoseconds())/metrics15sCellNs*metrics15sCellNs + metrics15sCellNs, nil
}

// metrics15sHasColumn reports whether the local metrics_15s has the column.
func metrics15sHasColumn(db clickhouse.Conn, dbname string, column string) (bool, error) {
	var n uint64
	err := db.QueryRow(context.Background(),
		"SELECT count() FROM system.columns WHERE database = $1 AND table = 'metrics_15s' AND name = $2",
		dbname, column).Scan(&n)
	return n > 0, err
}
