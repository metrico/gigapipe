//go:build integration

// PromQL served from the 1h tier. The reader on GIGAPIPE_1H_URL runs with
// GIGAPIPE_METRICS_READ_TIER=1h; the reader on GIGAPIPE_URL selects the tier per query.

package integration

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/writer/utils/proto/prompb"
)

var forced1h = envURL("GIGAPIPE_1H_URL", "http://localhost:3102")

func waitReadyAt(t *testing.T, base string) {
	t.Helper()
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(time.Second) {
		resp, err := http.Get(base + "/api/v1/status/buildinfo")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
	}
	t.Fatalf("gigapipe at %s never became ready", base)
}

// tierCount waits until the 1h tier holds want samples of the metric name.
func tierCount(t *testing.T, name, want string) {
	t.Helper()
	eventually(t, fmt.Sprintf("SELECT sum(count) FROM metrics_1h WHERE fingerprint IN "+
		"(SELECT fingerprint FROM metric_series WHERE name = '%s')", name), want)
}

// tablesRead returns the metric tables ClickHouse read for the queries carrying marker.
func tablesRead(t *testing.T, marker string) string {
	t.Helper()
	clickhouseQuery(t, "SYSTEM FLUSH LOGS")
	return clickhouseQuery(t, fmt.Sprintf("SELECT arrayStringConcat(arraySort(groupUniqArrayArray("+
		"arrayFilter(x -> x LIKE '%%.metric%%' AND x NOT LIKE '%%.metric_series', tables))), ',') "+
		"FROM system.query_log WHERE type = 'QueryFinish' AND query LIKE '%%%s%%' "+
		"AND query NOT LIKE '%%system.query_log%%'", marker))
}

func TestPromQLReadTierPicksTheTable(t *testing.T) {
	waitReadyAt(t, forced1h)
	name, t0 := writeProbeAt(t, time.Now().Add(-3*time.Hour).Truncate(time.Hour).UnixMilli())
	tierCount(t, name, "53")
	sel := func(tag string) string { return fmt.Sprintf(`%s{instance="", job!="%s"}`, name, tag) }

	// Inside raw's lifetime the per-query reader reads raw samples.
	tag := "tier_auto_raw"
	if got := instantFrom(t, baseURL(), fmt.Sprintf("rate(%s[5m])", sel(tag)), t0+300000, 0); len(got) != 1 {
		t.Errorf("rate[5m] at 00:05 = %v, want one series", got)
	}
	if tables := tablesRead(t, tag); tables != "cloki.metric_samples" {
		t.Errorf("per-query read %q, want raw samples only", tables)
	}

	// The 1h tier's bucket ending at 01:00 holds the last sample at 00:10, 50 minutes back.
	tag = "tier_1h_x"
	if got := instantFrom(t, forced1h, sel(tag), t0+3600000, 0); len(got) != 0 {
		t.Errorf("1h tier at 01:00 = %v, want nothing", got)
	}
	if got := instantFrom(t, forced1h, fmt.Sprintf("increase(%s[1h])", sel(tag)), t0+3600000, 0); pointAt(got, t0+3600000) == "absent" {
		t.Errorf("1h tier increase[1h] at 01:00 = %v, want a value", got)
	}
	if tables := tablesRead(t, tag); tables != "cloki.metrics_1h" {
		t.Errorf("1h tier read %q, want the 1h tier only", tables)
	}
}

// approximateFromATier lists the functions a tier serves approximately.
var approximateFromATier = map[string]bool{"irate": true, "idelta": true}

// largeSamples rises by step every 15s over n samples after t0 from base, large next to its spread.
func largeSamples(t0, n int64, base, step float64) []*prompb.Sample {
	var res []*prompb.Sample
	for k := int64(0); k < n; k++ {
		res = append(res, &prompb.Sample{Timestamp: t0 + (k+1)*15000, Value: base + step*float64(k)})
	}
	return res
}

func TestPromQLForcedTierEqualsTheEngineOverRawSamplesAtAlignedReads(t *testing.T) {
	waitReadyAt(t, forced1h)
	t0 := time.Now().Add(-4 * time.Hour).Truncate(time.Hour).UnixMilli()
	name := fmt.Sprintf("it_tier_aligned_%d", time.Now().UnixNano())
	// Two hours of samples, so each 1h and 2h window is regularly scraped throughout.
	const n = 480
	ts := func(instance string, samples []*prompb.Sample) *prompb.TimeSeries {
		return &prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name},
			{Name: "instance", Value: instance}, {Name: "job", Value: "probe"}}, Samples: samples}
	}
	counter, gauge := counterAndGauge(t0, 0, n)
	remoteWrite(t, ts("counter", counter), ts("gauge", gauge),
		ts("1e9", largeSamples(t0, n, 1e9, 1)), ts("ts", largeSamples(t0, n, 1790796900, 15)))
	tierCount(t, name, fmt.Sprint(4*n))
	start, end := t0-3600000, t0+3*3600000
	type expr struct {
		query string
		exact bool
	}
	var queries []expr
	for _, fn := range []string{"rate", "increase", "delta", "irate", "idelta", "resets", "changes",
		"count_over_time", "sum_over_time", "min_over_time", "max_over_time", "avg_over_time",
		"stddev_over_time", "stdvar_over_time", "present_over_time", "last_over_time", "absent_over_time"} {
		for _, r := range []string{"30m", "1h", "2h"} {
			// A 30m range is widened to the 1h bucket.
			queries = append(queries, expr{fmt.Sprintf("%s(%s[%s]%%s)", fn, name, r), !approximateFromATier[fn] && r != "30m"})
		}
	}
	queries = append(queries, expr{name + "%s", true})
	for _, q := range append([]expr(nil), queries...) {
		for _, agg := range []string{"sum by (job)", "max without (instance)", "min", "count", "avg by (instance)"} {
			queries = append(queries, expr{agg + " (" + q.query + ")", q.exact})
		}
	}
	var differ []string
	for _, q := range queries {
		pushed, raw := fmt.Sprintf(q.query, ""), fmt.Sprintf(q.query, " offset 1m")
		diffs := []string{sameSeries(rangeFrom(t, forced1h, pushed, start, end, 3600000, 0),
			rangeFrom(t, baseURL(), raw, start, end, 3600000, 60000))}
		for _, at := range []int64{t0 + 3600000, t0 + 2*3600000} {
			diffs = append(diffs, sameSeries(instantFrom(t, forced1h, pushed, at, 0), instantQuery(t, raw, at, 60000)))
		}
		for _, d := range diffs {
			if d == "" {
				continue
			}
			if q.exact {
				t.Errorf("%s from the 1h tier: %s", pushed, d)
			} else {
				differ = append(differ, pushed+": "+d)
			}
			break
		}
	}
	t.Logf("%d of %d expressions served from the 1h tier, all approximate there, differ from raw:\n%s",
		len(differ), len(queries), strings.Join(differ, "\n"))
}

func TestPromQLTierSumIsCompensatedAsTheRawRead(t *testing.T) {
	waitReadyAt(t, forced1h)
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Hour).UnixMilli()
	name := fmt.Sprintf("it_tier_sum_%d", time.Now().UnixNano())
	write := func(instance string, values ...float64) {
		var samples []*prompb.Sample
		for k, v := range values {
			samples = append(samples, &prompb.Sample{Timestamp: t0 + int64(k+1)*15000, Value: v})
		}
		remoteWrite(t, &prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name},
			{Name: "instance", Value: instance}, {Name: "job", Value: "probe"}}, Samples: samples})
	}
	// A plain sum loses each 1 against 1e16.
	write("kahan", 1e16, 1, 1, 1, 1)
	write("inf", math.Inf(1), 1)
	write("nan", math.Inf(1), math.Inf(-1))
	tierCount(t, name, "9")
	at := t0 + 3600000
	for _, tc := range []struct {
		instance string
		sum      float64
		n        float64
	}{
		{"kahan", 10000000000000004, 5}, {"inf", math.Inf(1), 2}, {"nan", math.NaN(), 2},
	} {
		for fn, want := range map[string]float64{"sum_over_time": tc.sum, "avg_over_time": tc.sum / tc.n} {
			q := fmt.Sprintf(`%s(%s{instance="%s"}[1h]%%s)`, fn, name, tc.instance)
			pushed := fmt.Sprintf(q, "")
			tier := instantFrom(t, forced1h, pushed, at, 0)
			if d := sameSeries(tier, instantQuery(t, fmt.Sprintf(q, " offset 1m"), at, 60000)); d != "" {
				t.Errorf("%s from the 1h tier differs from raw: %s", pushed, d)
			}
			if len(tier) != 1 {
				t.Errorf("%s from the 1h tier: %d series, want 1", pushed, len(tier))
			}
			w := strconv.FormatFloat(want, 'g', 17, 64)
			for _, pts := range tier {
				if got := strconv.FormatFloat(pts[at], 'g', 17, 64); got != w {
					t.Errorf("%s from the 1h tier = %s, want %s", pushed, got, w)
				}
			}
		}
	}
}

func TestPromQLEngineReadsOfTheTierAnswerAsRawOverWholeBuckets(t *testing.T) {
	waitReadyAt(t, forced1h)
	t0 := time.Now().Add(-8 * time.Hour).Truncate(time.Hour).UnixMilli()
	name := fmt.Sprintf("it_tier_engine_%d", time.Now().UnixNano())
	// Six hours of samples.
	counter, gauge := counterAndGauge(t0, 0, 1440)
	remoteWrite(t,
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "kind", Value: "counter"}}, Samples: counter},
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "kind", Value: "gauge"}}, Samples: gauge})
	tierCount(t, name, "2880")
	at := t0 + 6*3600000
	for _, inner := range []string{"rate(%s[1h])", "increase(%s[2h])", "resets(%s[2h])", "sum_over_time(%s[1h])",
		"max_over_time(%s[1h])", "min_over_time(%s[2h])", "last_over_time(%s[1h])"} {
		// A subquery leaves its selector to the engine.
		q := fmt.Sprintf("max_over_time(("+inner+")[6h:1h])", name)
		tier := instantFrom(t, forced1h, q, at, 0)
		if len(tier) != 2 {
			t.Errorf("%s from the 1h tier: %d series, want 2", q, len(tier))
		}
		if d := sameSeries(tier, instantQuery(t, q, at, 0)); d != "" {
			t.Errorf("%s from the 1h tier differs from raw: %s", q, d)
		}
	}
}

// counterAndGauge returns n samples at 15s steps after t0: a counter that resets four times and
// a gauge. The salt varies the values per series.
func counterAndGauge(t0, salt, n int64) (counter, gauge []*prompb.Sample) {
	v := 3.0
	for k := int64(1); k <= n; k++ {
		switch k {
		case 10, 14, 60, 80:
			v = float64((k + salt) % 7)
		default:
			v += float64((k+salt)%5 + 1)
		}
		counter = append(counter, &prompb.Sample{Timestamp: t0 + k*15000, Value: v})
		gauge = append(gauge, &prompb.Sample{Timestamp: t0 + k*15000, Value: float64((k*37 + salt*11) % 101)})
	}
	return counter, gauge
}
