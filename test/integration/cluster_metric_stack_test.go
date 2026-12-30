//go:build integration

// The metric stack on a ClickHouse cluster. These tests run only with CLUSTER_NAME set, against
// the two-shard stack of scripts/test/e2e/docker-compose.yml overridden by
// docker-compose.cluster.yml in this directory:
//
//	docker compose -f scripts/test/e2e/docker-compose.yml -f test/integration/docker-compose.cluster.yml up -d --build
//	CLUSTER_NAME=test_cluster_two_shards GIGAPIPE_URL=http://a:b@localhost:3102 \
//	CLICKHOUSE_HTTP_URL=http://qryn:q1w2e3r4@localhost:18123 CLICKHOUSE2_HTTP_URL=http://qryn:q1w2e3r4@localhost:18124 \
//	go test -tags integration -count=1 -run TestCluster ./test/integration/
//
// CLICKHOUSE_HTTP_URL is the shard gigapipe connects to; CLICKHOUSE2_HTTP_URL is the other.

package integration

import (
	"fmt"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/writer/utils/proto/prompb"
)

// clusterName returns CLUSTER_NAME, skipping the test without it.
func clusterName(t *testing.T) string {
	t.Helper()
	name := os.Getenv("CLUSTER_NAME")
	if name == "" {
		t.Skip("CLUSTER_NAME is not set")
	}
	return name
}

// shards returns the HTTP URLs of the two shards.
func shards(t *testing.T) []string {
	t.Helper()
	res := []string{os.Getenv("CLICKHOUSE_HTTP_URL"), os.Getenv("CLICKHOUSE2_HTTP_URL")}
	if res[0] == "" || res[1] == "" {
		t.Fatal("CLICKHOUSE_HTTP_URL and CLICKHOUSE2_HTTP_URL must name the two shards")
	}
	return res
}

// holders returns, for each fingerprint of fps found in the local table, the shards holding it.
func holders(t *testing.T, table string, fps []uint64) map[uint64][]int {
	t.Helper()
	list := make([]string, len(fps))
	for i, fp := range fps {
		list[i] = strconv.FormatUint(fp, 10)
	}
	res := map[uint64][]int{}
	for i, base := range shards(t) {
		out := clickhouseQueryAt(t, base, fmt.Sprintf("SELECT DISTINCT fingerprint FROM %s WHERE fingerprint IN (%s)",
			table, strings.Join(list, ",")))
		for _, line := range strings.Fields(out) {
			fp, err := strconv.ParseUint(line, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			res[fp] = append(res[fp], i)
		}
	}
	return res
}

// fingerprintsNamed returns the fingerprint of each series whose name starts with prefix.
func fingerprintsNamed(t *testing.T, prefix string) []uint64 {
	t.Helper()
	var res []uint64
	for _, line := range strings.Fields(clickhouseQuery(t, fmt.Sprintf(
		"SELECT DISTINCT fingerprint FROM metric_series_dist WHERE startsWith(name, '%s')", prefix))) {
		fp, err := strconv.ParseUint(line, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		res = append(res, fp)
	}
	return res
}

func TestClusterKeepsEverythingOfASeriesOnOneShard(t *testing.T) {
	clusterName(t)
	waitReady(t)
	prefix := fmt.Sprintf("it_cluster_coloc_%d_", time.Now().UnixNano())
	t0 := time.Now().Add(-2 * time.Hour).Truncate(time.Hour).UnixMilli()
	const n = 16
	var req []*prompb.TimeSeries
	for i := range n {
		req = append(req, &prompb.TimeSeries{
			Labels: []*prompb.Label{{Name: "__name__", Value: fmt.Sprintf("%s%d", prefix, i)}, {Name: "job", Value: "coloc"}},
			Samples: []*prompb.Sample{{Timestamp: t0 + 60000, Value: 1}, {Timestamp: t0 + 120000, Value: 2},
				{Timestamp: t0 + 360000, Value: 3}},
			Exemplars: []*prompb.Exemplar{{Labels: []*prompb.Label{{Name: "trace_id", Value: fmt.Sprint(i)}},
				Value: 2, Timestamp: t0 + 120000}},
		})
	}
	remoteWrite(t, req...)
	in := fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM metric_series WHERE startsWith(name, '%s'))", prefix)
	eventually(t, "SELECT count() FROM metric_samples_dist WHERE "+in, fmt.Sprint(3*n))
	eventually(t, "SELECT count() FROM metric_exemplars_dist WHERE "+in, fmt.Sprint(n))
	eventually(t, "SELECT sum(count) FROM metrics_1h_dist WHERE "+in, fmt.Sprint(3*n))

	fps := fingerprintsNamed(t, prefix)
	if len(fps) != n {
		t.Fatalf("%d series in metric_series_dist, want %d", len(fps), n)
	}
	series := holders(t, "metric_series", fps)
	perShard := map[int]int{}
	for _, fp := range fps {
		if len(series[fp]) != 1 {
			t.Fatalf("series %d is on shards %v", fp, series[fp])
		}
		perShard[series[fp][0]]++
	}
	if len(perShard) != 2 {
		t.Errorf("every series is on one shard: %v", perShard)
	}
	for _, table := range []string{"metric_samples", "metrics_1h", "metric_exemplars"} {
		got := holders(t, table, fps)
		for _, fp := range fps {
			if !slices.Equal(got[fp], series[fp]) {
				t.Errorf("%s of series %d is on shards %v, its series row on %v", table, fp, got[fp], series[fp])
			}
		}
	}
}

func TestClusterPromQLReproducesTheProbe(t *testing.T) {
	clusterName(t)
	waitReady(t)
	name := fmt.Sprintf("it_cluster_probe_%d", time.Now().UnixNano())
	t0 := offGridT0()
	end := t0 + 600000
	remoteWrite(t,
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "job", Value: "probe"}},
			Samples: probeSamples(t0)},
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "instance", Value: "b"}, {Name: "job", Value: "probe"}},
			Samples: gaugeSamples(t0)})
	eventually(t, fmt.Sprintf("SELECT count() FROM metric_samples_dist WHERE fingerprint IN "+
		"(SELECT fingerprint FROM metric_series WHERE name = '%s')", name), "54")

	sel := name + `{instance=""}`
	for _, tc := range []struct {
		query   string
		instant bool
		ts      int64
		want    string
	}{
		{"rate(%s[5m])", false, t0 + 300000, "0.06666667"},
		{"rate(%s[5m])", false, end, "0.04561404"},
		{"rate(%s[10m])", true, end, "0.05641026"},
		{"increase(%s[10m])", true, end, "33.84615"},
		{"resets(%s[10m])", true, end, "2"},
		{"changes(%s[10m])", true, end, "32"},
		{"count_over_time(%s[10m])", true, end, "33"},
		{"sum_over_time(%s[10m])", true, end, "273"},
		{"max_over_time(%s[10m])", true, end, "19"},
		{"sum by (job) (rate(%s[5m]))", false, end, "0.04561404"},
		{"%s", false, t0 + 300000, "17"},
		{"%s", false, t0 + 420000, "absent"},
		{"%s", true, end, "12"},
		{"rate(%s[5m] offset 1m)", true, end + 60000, "0.04561404"},
		{"%s offset 1m", true, end + 60000, "12"},
	} {
		query := fmt.Sprintf(tc.query, sel)
		var got series
		if tc.instant {
			got = instantQuery(t, query, tc.ts, 0)
		} else {
			got = rangeQuery(t, query, t0, end, 0)
		}
		if v := pointAt(got, tc.ts); v != tc.want {
			t.Errorf("%s at +%ds = %s, want %s", query, (tc.ts-t0)/1000, v, tc.want)
		}
	}
	// On a cluster the engine evaluates every query over raw samples.
	clickhouseQuery(t, "SYSTEM FLUSH LOGS")
	if n := clickhouseQuery(t, fmt.Sprintf("SELECT count() FROM system.query_log WHERE type = 'QueryFinish' "+
		"AND query LIKE '%%%s%%' AND query LIKE '%%ARRAY JOIN range(k_min%%' "+
		"AND query NOT LIKE '%%system.query_log%%'", name)); n != "0" {
		t.Errorf("%s queries ran as a pushdown on a cluster, want none", n)
	}
}

// pointAt formats the value of the one series of s at ts as the probe prints it.
func pointAt(s series, ts int64) string {
	if len(s) != 1 {
		return fmt.Sprintf("%d series", len(s))
	}
	for _, pts := range s {
		if v, ok := pts[ts]; ok {
			return fmt.Sprintf("%.7g", v)
		}
	}
	return "absent"
}

func TestClusterLabelEndpointsAndMetadata(t *testing.T) {
	clusterName(t)
	waitReady(t)
	sfx := time.Now().UnixNano()
	name := fmt.Sprintf("it_cluster_lbl_%d", sfx)
	key := fmt.Sprintf("it_cluster_key_%d", sfx)
	t0 := time.Now().Add(-time.Hour).Truncate(time.Second).UnixMilli()
	var req []*prompb.TimeSeries
	for i := range 8 {
		req = append(req, &prompb.TimeSeries{
			Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "job", Value: "lbl"}, {Name: "pod", Value: fmt.Sprint(i)},
				{Name: key, Value: "v"}},
			Samples:   []*prompb.Sample{{Timestamp: t0, Value: float64(i)}},
			Exemplars: []*prompb.Exemplar{{Labels: []*prompb.Label{{Name: "trace_id", Value: fmt.Sprintf("t%d", i)}}, Value: float64(i), Timestamp: t0}},
		})
	}
	remoteWriteRequest(t, &prompb.WriteRequest{Timeseries: req,
		Metadata: []*prompb.MetricMetadata{{Type: prompb.MetricMetadata_GAUGE, MetricFamilyName: name, Help: "First."}}})
	in := fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM metric_series WHERE name = '%s')", name)
	eventually(t, "SELECT count() FROM metric_exemplars_dist WHERE "+in, "8")
	eventually(t, fmt.Sprintf("SELECT count() FROM metric_metadata_dist WHERE name = '%s'", name), "1")
	remoteWriteRequest(t, &prompb.WriteRequest{
		Metadata: []*prompb.MetricMetadata{{Type: prompb.MetricMetadata_GAUGE, MetricFamilyName: name, Help: "Second."}}})
	eventually(t, fmt.Sprintf("SELECT help FROM metric_metadata_dist FINAL WHERE name = '%s'", name), "Second.")
	if got := clickhouseQuery(t, fmt.Sprintf("SELECT count() FROM metric_metadata_dist FINAL WHERE name = '%s'", name)); got != "1" {
		t.Errorf("metadata FINAL holds %s rows of %s, want 1", got, name)
	}
	var holding []string
	for i, base := range shards(t) {
		if c := clickhouseQueryAt(t, base, fmt.Sprintf("SELECT count() FROM metric_metadata WHERE name = '%s'", name)); c != "0" {
			holding = append(holding, fmt.Sprintf("shard %d: %s rows", i, c))
		}
	}
	if len(holding) != 1 {
		t.Errorf("metadata of %s on %v, want one shard", name, holding)
	}

	match := url.Values{"match[]": {name}}
	names, _ := labelGet(t, "/api/v1/labels", match)
	if got := decode[[]string](t, names.Data); !slices.Contains(got, "job") || !slices.Contains(got, "pod") {
		t.Errorf("labels = %v", got)
	}
	// Each shard's view indexes the label names of its own series; the wrapper reads them all.
	eventually(t, fmt.Sprintf("SELECT count() > 0 FROM metric_label_names_dist WHERE label = '%s'", key), "1")
	all, _ := labelGet(t, "/api/v1/labels", url.Values{})
	allNames := decode[[]string](t, all.Data)
	if !slices.Contains(allNames, key) || !slices.Contains(allNames, "pod") ||
		len(slices.Compact(slices.Clone(allNames))) != len(allNames) {
		t.Errorf("labels without a selector = %v, want each name once with %s and pod", allNames, key)
	}
	values, _ := labelGet(t, "/api/v1/label/pod/values", match)
	if got := decode[[]string](t, values.Data); len(got) != 8 {
		t.Errorf("pod values = %v, want 8", got)
	}
	list, _ := labelGet(t, "/api/v1/series", match)
	if got := decode[[]map[string]string](t, list.Data); len(got) != 8 {
		t.Errorf("series = %v, want 8", got)
	}
	meta, _ := labelGet(t, "/api/v1/metadata", url.Values{"metric": {name}})
	type entry struct {
		Type string `json:"type"`
		Help string `json:"help"`
	}
	if got := decode[map[string][]entry](t, meta.Data); len(got[name]) != 1 || got[name][0].Help != "Second." {
		t.Errorf("metadata = %v", got)
	}
	ex, _ := labelGet(t, "/api/v1/query_exemplars", url.Values{"query": {name},
		"start": {fmt.Sprint(t0/1000 - 60)}, "end": {fmt.Sprint(t0/1000 + 60)}})
	type exSeries struct {
		SeriesLabels map[string]string `json:"seriesLabels"`
		Exemplars    []any             `json:"exemplars"`
	}
	got := decode[[]exSeries](t, ex.Data)
	total := 0
	for _, s := range got {
		total += len(s.Exemplars)
	}
	if len(got) != 8 || total != 8 {
		t.Errorf("exemplars: %d series, %d exemplars, want 8 and 8", len(got), total)
	}
}

// writeClusterTierSeries writes eight counters with resets and eight gauges, one per pod, over an hour, waits for
// the 1h tier, and returns the metric name, the hour's start and each pod's gauge samples.
func writeClusterTierSeries(t *testing.T) (string, int64, map[int][]float64) {
	t.Helper()
	name := fmt.Sprintf("it_cluster_extreme_%d", time.Now().UnixNano())
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Hour).UnixMilli()
	gauges := map[int][]float64{}
	var req []*prompb.TimeSeries
	for pod := range 8 {
		counter, gauge := counterAndGauge(t0, int64(pod), 240)
		for _, g := range gauge {
			gauges[pod] = append(gauges[pod], g.Value)
		}
		for kind, samples := range map[string][]*prompb.Sample{"counter": counter, "gauge": gauge} {
			req = append(req, &prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name},
				{Name: "kind", Value: kind}, {Name: "pod", Value: fmt.Sprint(pod)}}, Samples: samples})
		}
	}
	remoteWrite(t, req...)
	in := fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM metric_series WHERE name = '%s')", name)
	eventually(t, "SELECT sum(count) FROM metrics_1h_dist WHERE "+in, "3840")
	shardsUsed := map[int]bool{}
	for _, hs := range holders(t, "metric_series", fingerprintsNamed(t, name)) {
		for _, h := range hs {
			shardsUsed[h] = true
		}
	}
	if len(shardsUsed) != 2 {
		t.Fatalf("series of %s on shards %v, want both", name, shardsUsed)
	}
	return name, t0, gauges
}

func TestClusterGaugeExtremesReadTheHourTierAsRaw(t *testing.T) {
	clusterName(t)
	waitReady(t)
	name, t0, gauges := writeClusterTierSeries(t)
	// A 31-day window starts past raw's 30-day lifetime, so the 1h tier serves it.
	at := t0 + 3600000
	for _, fn := range []string{"max_over_time", "min_over_time"} {
		tag := fmt.Sprintf("cluster_extreme_%s_%d", fn, t0)
		q := fmt.Sprintf(`%s(%s{kind="gauge", job!="%s"}[31d])`, fn, name, tag)
		want := series{}
		for pod, vs := range gauges {
			v := slices.Max(vs)
			if fn == "min_over_time" {
				v = slices.Min(vs)
			}
			want[fmt.Sprintf("kind=gauge,pod=%d", pod)] = map[int64]float64{at: v}
		}
		// The cluster's writer labels every series service_name=unknown.
		got := series{}
		for k, v := range instantFrom(t, baseURL(), q, at, 0) {
			got[strings.ReplaceAll(k, ",service_name=unknown", "")] = v
		}
		if d := sameSeries(got, want); d != "" {
			t.Errorf("%s differs from the written samples: %s", q, d)
		}
		if tables := tablesRead(t, tag); !strings.Contains(tables, "metrics_1h_dist") || strings.Contains(tables, "metric_samples") {
			t.Errorf("%s read %q, want the 1h tier's distributed table", q, tables)
		}
	}
}

func TestClusterCounterSubqueryOnTiersMatchesRaw(t *testing.T) {
	clusterName(t)
	waitReady(t)
	name, t0, _ := writeClusterTierSeries(t)
	at := t0 + 3600000
	// The subquery's range picks the tier; the short raw range covers the same data from raw.
	for _, tc := range []struct{ tier, raw, table string }{
		{"max_over_time(rate(%s[1h])[31d:1h])", "max_over_time(rate(%s[1h])[2h:1h])", "metrics_1h_dist"},
	} {
		tag := fmt.Sprintf("cluster_subquery_%s_%d", strings.TrimSuffix(tc.table, "_dist"), t0)
		sel := func(tag string) string { return fmt.Sprintf(`%s{kind="counter", job!="%s"}`, name, tag) }
		q := fmt.Sprintf(tc.tier, sel(tag))
		got := instantFrom(t, baseURL(), q, at, 0)
		if len(got) != 8 {
			t.Errorf("%s: %d series, want 8", q, len(got))
		}
		rawTag := fmt.Sprintf("cluster_baseline_%s_%d", strings.TrimSuffix(tc.table, "_dist"), t0)
		raw := fmt.Sprintf(tc.raw, sel(rawTag))
		if d := sameSeries(got, instantFrom(t, baseURL(), raw, at, 0)); d != "" {
			t.Errorf("%s differs from raw: %s", q, d)
		}
		if tables := tablesRead(t, rawTag); !strings.Contains(tables, "metric_samples") || strings.Contains(tables, "metrics_") {
			t.Errorf("%s read %q, want metric_samples only", raw, tables)
		}
		if tables := tablesRead(t, tag); !strings.Contains(tables, tc.table) || strings.Contains(tables, "metric_samples") {
			t.Errorf("%s read %q, want %s", q, tables, tc.table)
		}
	}
}
