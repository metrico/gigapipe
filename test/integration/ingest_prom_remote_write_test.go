//go:build integration

// Ingestion conformance for Prometheus remote-write (M8, #924). What a
// Prometheus server sends is checked where gigapipe stores it, in ClickHouse:
// which tables get rows, and the fingerprint, labels, timestamps and values in
// them. The M2 metrics round trip checks the same data through the query API.
//
// The expected values are what gigapipe stores today, measured against a real
// stack. If a case fails after an intended change, review the difference and
// edit the case by hand. The ClickHouse helpers are in ingest_loki_push_test.go.

package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/test/integration/seed"
)

// The metric tables a remote write fills.
const (
	metricSeriesTable  = "metric_series"      // one row per series, merged by fingerprint
	metricSamplesTable = "metric_samples"     // one row per sample
	metricLabelsTable  = "metric_label_names" // one row per label name, filled by a materialized view
	metricsRollupTable = "metrics_1h"         // the 1-hour tier, filled by a materialized view
)

// pinnedMetricFingerprint is the fingerprint gigapipe gives the series
// m8_pinned{app="checkout", case="pinned-fingerprint", pod="p1"} with the
// default fingerprint function (CityHash) and the metric name prefix.
const pinnedMetricFingerprint = "4612410781047849971"

// remoteWritePaths are the URLs gigapipe accepts remote-write on
// (writer/router/prom.go).
var remoteWritePaths = []string{"/api/v1/prom/remote/write", "/v1/prom/remote/write", "/prom/remote/write", "/api/prom/remote/write"}

func TestPromRemoteWriteConformance(t *testing.T) {
	run := fmt.Sprintf("rw-%d", time.Now().UnixNano())
	start := time.Now().Add(-10 * time.Minute).Truncate(time.Minute)

	// The M2 seed: 8 series (a counter and a gauge per pod), 40 samples each.
	t.Run("seed metrics", func(t *testing.T) {
		series := seed.Default(run, start).Metrics()
		remoteWriteTo(t, remoteWritePaths[0], seed.PromRemoteWrite(series))
		assertSeedMetricsStored(t, run, series)
	})

	t.Run("every remote-write URL stores the same way", func(t *testing.T) {
		for i, path := range remoteWritePaths {
			remoteWriteTo(t, path, seed.PromRemoteWrite([]seed.MetricSeries{{
				Labels:  map[string]string{"__name__": "m8_path_probe", seed.RunLabel: run, "case": fmt.Sprintf("path-%d", i)},
				Samples: []seed.MetricSample{{Time: start, Value: float64(i)}},
			}}))
		}
		for i, path := range remoteWritePaths {
			name := fmt.Sprintf("path-%d", i)
			series := waitForMetricCase(t, run, name, 1)
			want := map[string]string{"__name__": "m8_path_probe", seed.RunLabel: run, "case": name, "service_name": "unknown"}
			if !maps.Equal(series.Labels, want) || series.Name != "m8_path_probe" {
				t.Errorf("%s: name %q labels %v, want %q %v", path, series.Name, series.Labels, "m8_path_probe", want)
			}
			got := metricSamplesWhere(t, "fingerprint = "+series.Fingerprint)
			wantSamples := []metricSampleRow{{series.Fingerprint, start.UnixMilli(), float64(i)}}
			if !slices.Equal(got, wantSamples) {
				t.Errorf("%s: samples %v, want %v", path, got, wantSamples)
			}
		}
	})

	t.Run("fingerprint is pinned", func(t *testing.T) {
		// A millisecond time only this run uses, so earlier runs' samples of
		// this fixed series don't count.
		at := time.Now().Add(-5 * time.Minute).Truncate(time.Millisecond)
		remoteWriteTo(t, remoteWritePaths[0], seed.PromRemoteWrite([]seed.MetricSeries{{
			Labels:  map[string]string{"__name__": "m8_pinned", "app": "checkout", "case": "pinned-fingerprint", "pod": "p1"},
			Samples: []seed.MetricSample{{Time: at, Value: 42.5}},
		}}))
		got := waitForMetricSamples(t, fmt.Sprintf("fingerprint = %s AND timestamp = fromUnixTimestamp64Milli(%d)", pinnedMetricFingerprint, at.UnixMilli()), 1)
		want := []metricSampleRow{{pinnedMetricFingerprint, at.UnixMilli(), 42.5}}
		if !slices.Equal(got, want) {
			t.Errorf("samples %v, want %v", got, want)
		}
		wantLabels := map[string]string{"__name__": "m8_pinned", "app": "checkout", "case": "pinned-fingerprint", "pod": "p1", "service_name": "checkout"}
		for _, s := range waitForMetricSeries(t, "fingerprint = "+pinnedMetricFingerprint, 1) {
			if !maps.Equal(s.Labels, wantLabels) {
				t.Errorf("series row %+v, want labels %v", s, wantLabels)
			}
		}
	})

	// Prometheus sends a series' samples over many requests.
	t.Run("the same series in two requests", func(t *testing.T) {
		labels := map[string]string{"__name__": "m8_repeat", seed.RunLabel: run, "case": "repeat"}
		remoteWriteTo(t, remoteWritePaths[0], seed.PromRemoteWrite([]seed.MetricSeries{{Labels: labels, Samples: []seed.MetricSample{{Time: start, Value: 1}}}}))
		remoteWriteTo(t, remoteWritePaths[0], seed.PromRemoteWrite([]seed.MetricSeries{{Labels: labels, Samples: []seed.MetricSample{{Time: start.Add(seed.ScrapeInterval), Value: 2}}}}))
		series := waitForMetricCase(t, run, "repeat", 2)
		if rows := metricSeriesWhere(t, metricCaseFilter(run, "repeat")); len(rows) != 1 {
			t.Fatalf("%d fingerprints for one series, want 1: %+v", len(rows), rows)
		}
		got := metricSamplesWhere(t, "fingerprint = "+series.Fingerprint)
		want := []metricSampleRow{
			{series.Fingerprint, start.UnixMilli(), 1},
			{series.Fingerprint, start.Add(seed.ScrapeInterval).UnixMilli(), 2},
		}
		if !slices.Equal(got, want) {
			t.Errorf("samples %v, want %v", got, want)
		}
		// last_seen may lag the newest sample by the series index lag.
		if first := start.UnixMilli(); series.FirstSeenMs != first || series.LastSeenMs < first {
			t.Errorf("seen %d..%d, want first seen %d", series.FirstSeenMs, series.LastSeenMs, first)
		}
	})

	// When a target disappears, Prometheus sends a staleness marker: a NaN with
	// the bit pattern 0x7ff0000000000002.
	t.Run("staleness marker is stored with its exact bits", func(t *testing.T) {
		stale := math.Float64frombits(0x7ff0000000000002)
		remoteWriteTo(t, remoteWritePaths[0], seed.PromRemoteWrite([]seed.MetricSeries{{
			Labels:  map[string]string{"__name__": "up", seed.RunLabel: run, "case": "stale", "instance": "10.0.0.1:9100", "job": "node"},
			Samples: []seed.MetricSample{{Time: start, Value: 1}, {Time: start.Add(seed.ScrapeInterval), Value: stale}},
		}}))
		series := waitForMetricCase(t, run, "stale", 2)
		var bits []string
		for _, row := range query(t, fmt.Sprintf("SELECT hex(reinterpretAsUInt64(value)) AS bits FROM %s FINAL WHERE fingerprint = %s ORDER BY timestamp",
			table(metricSamplesTable), series.Fingerprint)) {
			bits = append(bits, fmt.Sprint(row["bits"]))
		}
		if want := []string{"3FF0000000000000", "7FF0000000000002"}; !slices.Equal(bits, want) {
			t.Errorf("value bits %v, want %v (1, then the staleness marker)", bits, want)
		}
	})

	// Prometheus 3 accepts UTF-8 metric and label names, as OpenTelemetry
	// names them.
	t.Run("UTF-8 names: label names cleaned up, the metric name kept", func(t *testing.T) {
		remoteWriteTo(t, remoteWritePaths[0], seed.PromRemoteWrite([]seed.MetricSeries{{
			Labels:  map[string]string{"__name__": "http.server.request.duration", seed.RunLabel: run, "case": "utf8", "http.request.method": "GET"},
			Samples: []seed.MetricSample{{Time: start, Value: 0.25}},
		}}))
		series := waitForMetricCase(t, run, "utf8", 1)
		want := map[string]string{"__name__": "http.server.request.duration", seed.RunLabel: run, "case": "utf8", "http_request_method": "GET", "service_name": "unknown"}
		if !maps.Equal(series.Labels, want) || series.Name != "http.server.request.duration" {
			t.Errorf("name %q labels %v, want %q %v", series.Name, series.Labels, "http.server.request.duration", want)
		}
	})
}

// assertSeedMetricsStored checks every row the seed series of one run should
// give: a series row per series, a sample per scrape, the label names, and
// the 1-hour tier.
func assertSeedMetricsStored(t *testing.T, run string, series []seed.MetricSeries) {
	t.Helper()
	total := 0
	for _, s := range series {
		total += len(s.Samples)
	}
	runFilter := fmt.Sprintf("labels[%s] = %s", sqlString(seed.RunLabel), sqlString(run))
	waitForMetricSamples(t, fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM %s WHERE %s)", table(metricSeriesTable), runFilter), total)

	rows := waitForMetricSeries(t, runFilter, len(series))
	if len(rows) != len(series) {
		t.Errorf("%d series in %s, want %d", len(rows), metricSeriesTable, len(series))
	}
	for _, s := range series {
		// service_name is copied from app.
		labels := map[string]string{"__name__": s.Labels["__name__"], "app": s.Labels["app"], seed.RunLabel: s.Labels[seed.RunLabel],
			"pod": s.Labels["pod"], "service_name": s.Labels["app"]}
		i := slices.IndexFunc(rows, func(r metricSeriesRow) bool { return maps.Equal(r.Labels, labels) })
		if i < 0 {
			t.Errorf("no %s row with labels %v", metricSeriesTable, labels)
			continue
		}
		row := rows[i]
		fp := row.Fingerprint
		first, last := s.Samples[0].Time.UnixMilli(), s.Samples[len(s.Samples)-1].Time.UnixMilli()
		if row.Name != labels["__name__"] || row.FirstSeenMs != first || row.LastSeenMs != last {
			t.Errorf("%s row %+v: want name %s, seen %d..%d", metricSeriesTable, row, labels["__name__"], first, last)
		}

		// Remote-write timestamps are milliseconds, stored as they are.
		var want []metricSampleRow
		sum, minV, maxV := 0.0, math.Inf(1), math.Inf(-1)
		for _, sample := range s.Samples {
			want = append(want, metricSampleRow{fp, sample.Time.UnixMilli(), sample.Value})
			sum += sample.Value
			minV, maxV = min(minV, sample.Value), max(maxV, sample.Value)
		}
		if got := metricSamplesWhere(t, "fingerprint = "+fp); !slices.Equal(got, want) {
			t.Errorf("%v: %s rows\n got %v\nwant %v", labels, metricSamplesTable, got, want)
		}

		rollup := query(t, fmt.Sprintf("SELECT toString(sum(count)) AS r_count, toString(sumKahanIfMerge(sum)) AS r_sum, toString(argMinIfMerge(min).2) AS r_min, "+
			"toString(argMaxIfMerge(max).2) AS r_max, toString(maxIfMerge(last).2) AS r_last FROM %s WHERE fingerprint = %s",
			table(metricsRollupTable), fp))
		wantRollup := fmt.Sprintf("count %d, sum %s, min %s, max %s, last %s", len(s.Samples),
			formatFloat(sum), formatFloat(minV), formatFloat(maxV), formatFloat(s.Samples[len(s.Samples)-1].Value))
		if len(rollup) != 1 {
			t.Fatalf("%v: %d %s rows, want 1", labels, len(rollup), metricsRollupTable)
		}
		r := rollup[0]
		if got := fmt.Sprintf("count %v, sum %v, min %v, max %v, last %v",
			r["r_count"], r["r_sum"], r["r_min"], r["r_max"], r["r_last"]); got != wantRollup {
			t.Errorf("%v: %s %s, want %s", labels, metricsRollupTable, got, wantRollup)
		}
	}

	// Every label name is seen up to this run's last sample.
	var lastMs int64
	for _, s := range series {
		lastMs = max(lastMs, s.Samples[len(s.Samples)-1].Time.UnixMilli())
	}
	var names []string
	for _, row := range query(t, fmt.Sprintf("SELECT label FROM %s FINAL WHERE label IN ('__name__', 'app', %s, 'pod', 'service_name') "+
		"AND last_seen >= fromUnixTimestamp64Milli(%d) ORDER BY label",
		table(metricLabelsTable), sqlString(seed.RunLabel), lastMs)) {
		names = append(names, fmt.Sprint(row["label"]))
	}
	if want := []string{"__name__", "app", seed.RunLabel, "pod", "service_name"}; !slices.Equal(names, want) {
		t.Errorf("%s rows %v, want %v", metricLabelsTable, names, want)
	}
}

// metricSeriesRow is a series of the series table, its rows merged.
type metricSeriesRow struct {
	Fingerprint string            `json:"fp"`
	Name        string            `json:"s_name"`
	Labels      map[string]string `json:"s_labels"`
	FirstSeenMs int64             `json:"first_ms"`
	LastSeenMs  int64             `json:"last_ms"`
}

// metricSampleRow is a row of the samples table.
type metricSampleRow struct {
	Fingerprint string
	TimestampMs int64
	Value       float64
}

func metricSeriesWhere(t *testing.T, where string) []metricSeriesRow {
	t.Helper()
	var out []metricSeriesRow
	for _, row := range query(t, fmt.Sprintf("SELECT toString(fingerprint) AS fp, any(name) AS s_name, any(labels) AS s_labels, "+
		"toUnixTimestamp64Milli(min(first_seen)) AS first_ms, toUnixTimestamp64Milli(max(last_seen)) AS last_ms "+
		"FROM %s WHERE %s GROUP BY fingerprint ORDER BY fp SETTINGS output_format_json_quote_64bit_integers = 0", table(metricSeriesTable), where)) {
		raw, _ := json.Marshal(row)
		var s metricSeriesRow
		if err := json.Unmarshal(raw, &s); err != nil {
			t.Fatalf("%s row %s: %v", metricSeriesTable, raw, err)
		}
		out = append(out, s)
	}
	return out
}

func metricSamplesWhere(t *testing.T, where string) []metricSampleRow {
	t.Helper()
	var out []metricSampleRow
	for _, row := range query(t, fmt.Sprintf("SELECT toString(fingerprint) AS fp, toString(toUnixTimestamp64Milli(timestamp)) AS ts, value "+
		"FROM %s FINAL WHERE %s ORDER BY fingerprint, timestamp", table(metricSamplesTable), where)) {
		ts, err := strconv.ParseInt(fmt.Sprint(row["ts"]), 10, 64)
		if err != nil {
			t.Fatalf("%s row %v: timestamp: %v", metricSamplesTable, row, err)
		}
		value, _ := row["value"].(float64)
		out = append(out, metricSampleRow{fmt.Sprint(row["fp"]), ts, value})
	}
	return out
}

// waitForMetricSamples waits until the samples table has want rows matching
// where, since gigapipe inserts asynchronously, and returns them.
func waitForMetricSamples(t *testing.T, where string, want int) []metricSampleRow {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := metricSamplesWhere(t, where)
		if len(got) == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 30s %s has %d rows where %s, want %d: %v", metricSamplesTable, len(got), where, want, got)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// waitForMetricSeries waits until the series table has at least want series
// matching where, and returns them. gigapipe writes series rows and samples
// separately, so samples being there doesn't mean the series rows are.
func waitForMetricSeries(t *testing.T, where string, want int) []metricSeriesRow {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := metricSeriesWhere(t, where)
		if len(got) >= want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 30s %s has %d series where %s, want %d: %+v", metricSeriesTable, len(got), where, want, got)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// metricCaseFilter selects the series of one hand-written case.
func metricCaseFilter(run, name string) string {
	return fmt.Sprintf("labels[%s] = %s AND labels['case'] = %s", sqlString(seed.RunLabel), sqlString(run), sqlString(name))
}

// waitForMetricCase waits until the series of one hand-written case has
// samples samples, then returns it.
func waitForMetricCase(t *testing.T, run, name string, samples int) metricSeriesRow {
	t.Helper()
	where := metricCaseFilter(run, name)
	waitForMetricSamples(t, fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM %s WHERE %s)", table(metricSeriesTable), where), samples)
	return waitForMetricSeries(t, where, 1)[0]
}

// formatFloat formats v the way ClickHouse's toString does for the whole
// numbers the seed uses.
func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// remoteWriteTo sends body to path with the headers Prometheus sends. It is
// postRemoteWrite (metrics_roundtrip_test.go) with the path as a parameter.
func remoteWriteTo(t *testing.T, path string, body []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL()+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("remote write to %s: status %d, body %q", path, resp.StatusCode, raw)
	}
}
