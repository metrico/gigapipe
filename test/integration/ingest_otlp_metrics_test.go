//go:build integration

// Ingestion conformance for OTLP metrics (M8, #924). What an OpenTelemetry SDK
// or Collector sends to /v1/metrics (protobuf or JSON) and over OTLP/gRPC is
// checked where gigapipe stores it, in ClickHouse: the series and the metadata
// kept with them, the samples, the label index and the 15-second rollup.
//
// The expected values are what gigapipe stores today, measured against a real
// stack. If a case fails after an intended change (for example #1032, #1016 or
// the samples table split in #972), review the difference and edit the case by
// hand. The table names and ClickHouse helpers are in ingest_loki_push_test.go
// and ingest_prom_remote_write_test.go.

package integration

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/test/integration/seed"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// pinnedOTLPMetricFingerprint is the fingerprint gigapipe gives the series of
// the gauge m8.otlp.pinned sent by service checkout, instance p1, with the
// attribute case="pinned-fingerprint", measured with the default fingerprint
// function (CityHash) on 2026-12-15.
const pinnedOTLPMetricFingerprint = "17444919834718282321"

const (
	temporalityCumulative = metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE
	temporalityDelta      = metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA
)

// metricScope is the instrumentation scope of every case but the pinned one,
// and metricScopeLabels the labels gigapipe makes of it.
var (
	metricScope       = &commonv1.InstrumentationScope{Name: "io.example.shop", Version: "1.2.0"}
	metricScopeLabels = map[string]string{"otel_scope_name": "io.example.shop", "otel_scope_version": "1.2.0"}
)

func TestOTLPMetricsConformance(t *testing.T) {
	run := fmt.Sprintf("otlpm-%d", time.Now().UnixNano())
	start := time.Now().Add(-10 * time.Minute).Truncate(time.Minute)
	at := func(d time.Duration) uint64 { return uint64(start.Add(d).UnixNano()) }
	// A process that started an hour before the first point, as an SDK sets
	// start_time_unix_nano on cumulative points.
	processStart := at(-time.Hour)
	checkout := []*commonv1.KeyValue{metricKV("service.name", "checkout"), metricKV("service.instance.id", "p1")}
	// labels returns the labels every case's series carries besides want:
	// the run, the case, the scope, and job, instance and service_name of the
	// checkout resource.
	labels := func(name string, want map[string]string) map[string]string {
		out := map[string]string{seed.RunLabel: run, "case": name, "job": "checkout", "instance": "p1", "service_name": "checkout"}
		maps.Copy(out, metricScopeLabels)
		maps.Copy(out, want)
		return out
	}

	// The M2 seed's 8 series, as an SDK in each pod sends them: one resource
	// per pod, a cumulative counter and a memory gauge.
	t.Run("seed metrics", func(t *testing.T) {
		series := seed.Default(run, start).Metrics()
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentProto, otlpSeedMetrics(series, processStart)))
		assertOTLPSeedMetricsStored(t, run, series)
	})

	t.Run("metric names carry the unit and _total", func(t *testing.T) {
		attrs := metricAttrs(run, "names")
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentProto, metricsRequest(checkout, metricScope,
			gaugeMetric("process.memory.usage", "By", "memory in use", intPoint(attrs, at(0), 104857600)),
			sumMetric("http.server.requests", "{request}", "requests served", temporalityCumulative, true, startedAt(processStart, intPoint(attrs, at(0), 42))),
			sumMetric("http.server.active_requests", "{request}", "requests in flight", temporalityCumulative, false, startedAt(processStart, intPoint(attrs, at(0), 3))),
			sumMetric("system.network.io", "By", "bytes moved", temporalityCumulative, true, startedAt(processStart, intPoint(attrs, at(0), 2048))),
			gaugeMetric("queue.size", "1", "jobs waiting", intPoint(attrs, at(0), 5)),
		)))
		assertMetricCase(t, run, "names", []metricSeries{
			{labels("names", map[string]string{"__name__": "process_memory_usage_bytes"}), metricMeta("gauge", "memory in use", "bytes"), []metricSample{{at(0), 104857600, ""}}},
			{labels("names", map[string]string{"__name__": "http_server_requests_total"}), metricMeta("counter", "requests served", ""), []metricSample{{at(0), 42, ""}}},
			{labels("names", map[string]string{"__name__": "http_server_active_requests"}), metricMeta("gauge", "requests in flight", ""), []metricSample{{at(0), 3, ""}}},
			{labels("names", map[string]string{"__name__": "system_network_io_bytes_total"}), metricMeta("counter", "bytes moved", "bytes"), []metricSample{{at(0), 2048, ""}}},
			{labels("names", map[string]string{"__name__": "queue_size"}), metricMeta("gauge", "jobs waiting", ""), []metricSample{{at(0), 5, ""}}},
		})
	})

	// service.namespace joins service.name in job, service.instance.id is the
	// instance, and the other resource attributes go to a target_info series
	// instead of each series.
	t.Run("resource: job, instance and target_info", func(t *testing.T) {
		attrs := metricAttrs(run, "resource")
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentProto, metricsRequest([]*commonv1.KeyValue{
			metricKV("service.namespace", "shop"), metricKV("service.name", "checkout"), metricKV("service.instance.id", run),
			metricKV("host.name", "node-a"), metricKV("os.type", "linux"),
		}, metricScope, gaugeMetric("queue.size", "1", "jobs waiting", intPoint(attrs, at(0), 5), intPoint(attrs, at(15*time.Second), 7)))))
		ids := map[string]string{"job": "shop/checkout", "instance": run, "service_name": "shop/checkout"}
		want := labels("resource", ids)
		want["__name__"] = "queue_size"
		assertMetricCase(t, run, "resource", []metricSeries{
			{want, metricMeta("gauge", "jobs waiting", ""), []metricSample{{at(0), 5, ""}, {at(15 * time.Second), 7, ""}}},
		})
		// One target_info sample per resource, at the time of its latest point.
		info := map[string]string{"__name__": "target_info", "host_name": "node-a", "os_type": "linux"}
		maps.Copy(info, ids)
		where := fmt.Sprintf("JSONExtractString(labels, '__name__') = 'target_info' AND JSONExtractString(labels, 'instance') = %s", sqlString(run))
		waitForSamples(t, fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM %s WHERE %s)", table(seriesTable), where), 1)
		assertMetricSeries(t, waitForSeries(t, where, 1), []metricSeries{
			{info, metricMeta("gauge", "", ""), []metricSample{{at(15 * time.Second), 1, ""}}},
		})
	})

	// An HTTP server duration histogram with buckets 0.1 and 1: 2 requests up
	// to 0.1s, 3 more up to 1s and 1 slower, and an exemplar of 0.5s.
	t.Run("histogram: cumulative buckets, _sum and _count", func(t *testing.T) {
		sum := 3.25
		trace := "4bf92f3577b34da6a3ce929d0e0e4736"
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentProto, metricsRequest(checkout, metricScope, &metricsv1.Metric{
			Name: "http.server.request.duration", Unit: "s", Description: "request duration",
			Data: &metricsv1.Metric_Histogram{Histogram: &metricsv1.Histogram{AggregationTemporality: temporalityCumulative,
				DataPoints: []*metricsv1.HistogramDataPoint{{
					Attributes: metricAttrs(run, "histogram"), StartTimeUnixNano: processStart, TimeUnixNano: at(0),
					Count: 6, Sum: &sum, BucketCounts: []uint64{2, 3, 1}, ExplicitBounds: []float64{0.1, 1},
					Exemplars: []*metricsv1.Exemplar{{TimeUnixNano: at(0), TraceId: mustHex(t, trace), SpanId: mustHex(t, "00f067aa0ba902b7"),
						Value: &metricsv1.Exemplar_AsDouble{AsDouble: 0.5}}},
				}},
			}},
		})))
		meta := metricMeta("histogram", "request duration", "seconds")
		series := func(name string, extra map[string]string) map[string]string {
			out := labels("histogram", map[string]string{"__name__": "http_server_request_duration_seconds" + name})
			maps.Copy(out, extra)
			return out
		}
		// The exemplar's trace id is on every bucket of the point, not only
		// on le="1", the bucket its 0.5s falls in, and not on _sum or _count.
		assertMetricCase(t, run, "histogram", []metricSeries{
			{series("_bucket", map[string]string{"le": "0.1"}), meta, []metricSample{{at(0), 2, trace}}},
			{series("_bucket", map[string]string{"le": "1"}), meta, []metricSample{{at(0), 5, trace}}},
			{series("_bucket", map[string]string{"le": "+Inf"}), meta, []metricSample{{at(0), 6, trace}}},
			{series("_sum", nil), meta, []metricSample{{at(0), 3.25, ""}}},
			{series("_count", nil), meta, []metricSample{{at(0), 6, ""}}},
		})
	})

	// Scale 1: bucket index k ends at 2^((k+1)/2). Offset 1 makes the two
	// buckets end at 2 and 2^1.5; one value is in the zero bucket.
	t.Run("exponential histogram: buckets from scale and offset", func(t *testing.T) {
		sum := 7.5
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentProto, metricsRequest(checkout, metricScope, &metricsv1.Metric{
			Name: "rpc.server.duration", Unit: "ms", Description: "call duration",
			Data: &metricsv1.Metric_ExponentialHistogram{ExponentialHistogram: &metricsv1.ExponentialHistogram{AggregationTemporality: temporalityCumulative,
				DataPoints: []*metricsv1.ExponentialHistogramDataPoint{{
					Attributes: metricAttrs(run, "exponential"), StartTimeUnixNano: processStart, TimeUnixNano: at(0),
					Count: 6, Sum: &sum, Scale: 1, ZeroCount: 1,
					Positive: &metricsv1.ExponentialHistogramDataPoint_Buckets{Offset: 1, BucketCounts: []uint64{2, 3}},
				}},
			}},
		})))
		meta := metricMeta("histogram", "call duration", "milliseconds")
		series := func(name string, extra map[string]string) map[string]string {
			out := labels("exponential", map[string]string{"__name__": "rpc_server_duration_milliseconds" + name})
			maps.Copy(out, extra)
			return out
		}
		assertMetricCase(t, run, "exponential", []metricSeries{
			{series("_bucket", map[string]string{"le": "2"}), meta, []metricSample{{at(0), 3, ""}}},
			{series("_bucket", map[string]string{"le": "2.82842712474619"}), meta, []metricSample{{at(0), 6, ""}}},
			{series("_bucket", map[string]string{"le": "+Inf"}), meta, []metricSample{{at(0), 6, ""}}},
			{series("_sum", nil), meta, []metricSample{{at(0), 7.5, ""}}},
			{series("_count", nil), meta, []metricSample{{at(0), 6, ""}}},
		})
	})

	// A summary, as the Collector forwards one scraped from a Prometheus
	// client (Go's GC pause durations).
	t.Run("summary: a series per quantile, _sum and _count", func(t *testing.T) {
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentProto, metricsRequest(checkout, metricScope, &metricsv1.Metric{
			Name: "go.gc.duration", Unit: "s", Description: "GC pauses",
			Data: &metricsv1.Metric_Summary{Summary: &metricsv1.Summary{DataPoints: []*metricsv1.SummaryDataPoint{{
				Attributes: metricAttrs(run, "summary"), StartTimeUnixNano: processStart, TimeUnixNano: at(0), Count: 10, Sum: 0.02,
				QuantileValues: []*metricsv1.SummaryDataPoint_ValueAtQuantile{{Quantile: 0.5, Value: 0.001}, {Quantile: 1, Value: 0.004}},
			}}}},
		})))
		meta := metricMeta("summary", "GC pauses", "seconds")
		series := func(name string, extra map[string]string) map[string]string {
			out := labels("summary", map[string]string{"__name__": "go_gc_duration_seconds" + name})
			maps.Copy(out, extra)
			return out
		}
		assertMetricCase(t, run, "summary", []metricSeries{
			{series("", map[string]string{"quantile": "0.5"}), meta, []metricSample{{at(0), 0.001, ""}}},
			{series("", map[string]string{"quantile": "1"}), meta, []metricSample{{at(0), 0.004, ""}}},
			{series("_sum", nil), meta, []metricSample{{at(0), 0.02, ""}}},
			{series("_count", nil), meta, []metricSample{{at(0), 10, ""}}},
		})
	})

	// An SDK set to delta temporality sends each interval's increase. A gauge
	// in the same request shows when the request has been stored.
	t.Run("delta counter: rejected in partial_success, nothing stored", func(t *testing.T) {
		got := postOTLPMetrics(t, otlpContentProto, metricsRequest(checkout, metricScope,
			sumMetric("http.server.requests", "{request}", "requests served", temporalityDelta, true,
				startedAt(at(-15*time.Second), intPoint(metricAttrs(run, "delta"), at(0), 3)),
				startedAt(at(0), intPoint(metricAttrs(run, "delta"), at(15*time.Second), 2))),
			gaugeMetric("queue.size", "1", "jobs waiting", intPoint(metricAttrs(run, "delta-sentinel"), at(0), 5)),
		))
		want := &colmetricspb.ExportMetricsServiceResponse{PartialSuccess: &colmetricspb.ExportMetricsPartialSuccess{
			RejectedDataPoints: 2,
			ErrorMessage:       `metric "http.server.requests": unsupported aggregation temporality AGGREGATION_TEMPORALITY_DELTA, only cumulative is supported`,
		}}
		if !proto.Equal(got, want) {
			t.Errorf("response %v, want %v", got, want)
		}
		waitForCase(t, run, "delta-sentinel", 1, 1)
		if rows := seriesWhere(t, metricCaseWhere(run, "delta")); len(rows) != 0 {
			t.Errorf("delta points stored: %+v", rows)
		}
	})

	// The Collector's Prometheus receiver flags a point "no recorded value"
	// when a scraped target disappears. Prometheus stores a staleness marker
	// then; gigapipe drops the point and doesn't report it.
	t.Run("a point with no recorded value is dropped without a word", func(t *testing.T) {
		attrs := metricAttrs(run, "no-value")
		got := postOTLPMetrics(t, otlpContentProto, metricsRequest(checkout, metricScope,
			sumMetric("http.server.requests", "{request}", "requests served", temporalityCumulative, true,
				startedAt(processStart, intPoint(attrs, at(0), 10)),
				&metricsv1.NumberDataPoint{Attributes: attrs, StartTimeUnixNano: processStart, TimeUnixNano: at(15 * time.Second),
					Flags: uint32(metricsv1.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK)}),
			gaugeMetric("queue.size", "1", "jobs waiting", intPoint(metricAttrs(run, "no-value-sentinel"), at(0), 5)),
		))
		assertNoPartialSuccess(t, got)
		waitForCase(t, run, "no-value-sentinel", 1, 1)
		assertMetricCase(t, run, "no-value", []metricSeries{
			{labels("no-value", map[string]string{"__name__": "http_server_requests_total"}), metricMeta("counter", "requests served", ""), []metricSample{{at(0), 10, ""}}},
		})
	})

	t.Run("JSON and gRPC store what protobuf stores", func(t *testing.T) {
		request := func(transport string) *metricsv1.MetricsData {
			return metricsRequest(checkout, metricScope, gaugeMetric("process.memory.usage", "By", "memory in use",
				intPoint(metricAttrs(run, "transport", metricKV("transport", transport)), at(0), 104857600)))
		}
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentProto, request("protobuf")))
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentJSON, request("json")))
		assertNoPartialSuccess(t, exportOTLPMetricsGRPC(t, request("grpc")))
		var want []metricSeries
		for _, transport := range []string{"protobuf", "json", "grpc"} {
			want = append(want, metricSeries{
				labels("transport", map[string]string{"__name__": "process_memory_usage_bytes", "transport": transport}),
				metricMeta("gauge", "memory in use", "bytes"), []metricSample{{at(0), 104857600, ""}},
			})
		}
		assertMetricCase(t, run, "transport", want)
	})

	t.Run("fingerprint is pinned", func(t *testing.T) {
		// A millisecond time only this run uses, so earlier runs' samples of
		// this fixed series don't count.
		ts := uint64(time.Now().Add(-5 * time.Minute).Truncate(time.Millisecond).UnixNano())
		assertNoPartialSuccess(t, postOTLPMetrics(t, otlpContentProto, metricsRequest(checkout, nil, gaugeMetric("m8.otlp.pinned", "", "",
			&metricsv1.NumberDataPoint{Attributes: []*commonv1.KeyValue{metricKV("case", "pinned-fingerprint")}, TimeUnixNano: ts,
				Value: &metricsv1.NumberDataPoint_AsDouble{AsDouble: 42.5}}))))
		got := waitForSamples(t, fmt.Sprintf("fingerprint = %s AND timestamp_ns = %d", pinnedOTLPMetricFingerprint, ts), 1)
		if want := []sampleRow{{pinnedOTLPMetricFingerprint, int64(ts), 42.5, "", sampleTypeMetric}}; !slices.Equal(got, want) {
			t.Errorf("samples %v, want %v", got, want)
		}
		// Only the metric-type row: this fixed series' rows from earlier runs
		// stay in the table, and the sample above already checks this run's type.
		wantLabels := map[string]string{"__name__": "m8_otlp_pinned", "case": "pinned-fingerprint", "instance": "p1", "job": "checkout", "service_name": "checkout"}
		for _, s := range waitForSeries(t, fmt.Sprintf("fingerprint = %s AND type = %d", pinnedOTLPMetricFingerprint, sampleTypeMetric), 1) {
			if !maps.Equal(s.labelMap(t), wantLabels) || s.Metadata != metricMeta("gauge", "", "") {
				t.Errorf("series row %+v, want labels %v and metadata %s", s, wantLabels, metricMeta("gauge", "", ""))
			}
		}
	})
}

// assertOTLPSeedMetricsStored checks every row the seed series of one run
// should give when sent as OTLP: a series row per series and day, with its
// metadata, a sample per point, the label index, and the 15-second rollup.
func assertOTLPSeedMetricsStored(t *testing.T, run string, series []seed.MetricSeries) {
	t.Helper()
	total, seriesRows := 0, 0
	for _, s := range series {
		total += len(s.Samples)
		seriesRows += len(sampleDays(s.Samples))
	}
	runFilter := fmt.Sprintf("JSONExtractString(labels, %s) = %s", sqlString(seed.RunLabel), sqlString(run))
	waitForSamples(t, fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM %s WHERE %s)", table(seriesTable), runFilter), total)

	byLabels := map[string][]seriesRow{}
	for _, s := range waitForSeries(t, runFilter, seriesRows) {
		byLabels[metricLabelKey(s.labelMap(t))] = append(byLabels[metricLabelKey(s.labelMap(t))], s)
	}
	if len(byLabels) != len(series) {
		t.Errorf("%d distinct label sets in %s, want %d", len(byLabels), seriesTable, len(series))
	}
	fingerprints := map[string]bool{}
	for _, s := range series {
		// The seed's app and pod are the resource's service and instance.
		labels := map[string]string{"__name__": s.Labels["__name__"], seed.RunLabel: s.Labels[seed.RunLabel],
			"job": s.Labels["app"], "instance": s.Labels["pod"], "service_name": s.Labels["app"]}
		maps.Copy(labels, metricScopeLabels)
		meta := metricMeta("gauge", "resident memory", "bytes")
		if s.Labels["__name__"] == "http_requests_total" {
			meta = metricMeta("counter", "requests served", "")
		}
		rows := byLabels[metricLabelKey(labels)]
		if len(rows) == 0 {
			t.Errorf("no %s row with labels %v", seriesTable, labels)
			continue
		}
		fp := rows[0].Fingerprint
		var gotDates []string
		for _, r := range rows {
			gotDates = append(gotDates, r.Date)
			if r.Fingerprint != fp || r.Type != sampleTypeMetric || r.Name != "" || r.Metadata != meta {
				t.Errorf("%s row %+v: want fingerprint %s, type %d, empty name, metadata %s", seriesTable, r, fp, sampleTypeMetric, meta)
			}
		}
		if dates := sampleDays(s.Samples); !slices.Equal(gotDates, dates) {
			t.Errorf("%v: dates %v, want %v", labels, gotDates, dates)
		}
		if fingerprints[fp] {
			t.Errorf("fingerprint %s is shared by two series", fp)
		}
		fingerprints[fp] = true

		// OTLP times are nanoseconds, stored as sent.
		var want []sampleRow
		sum, minV, maxV := 0.0, math.Inf(1), math.Inf(-1)
		for _, sample := range s.Samples {
			want = append(want, sampleRow{fp, sample.Time.UnixNano(), sample.Value, "", sampleTypeMetric})
			sum += sample.Value
			minV, maxV = min(minV, sample.Value), max(maxV, sample.Value)
		}
		if got := samplesWhere(t, "fingerprint = "+fp); !slices.Equal(got, want) {
			t.Errorf("%v: %s rows\n got %v\nwant %v", labels, samplesTable, got, want)
		}

		var index, wantIndex []string
		for _, row := range query(t, fmt.Sprintf("SELECT DISTINCT key, val, type FROM %s WHERE fingerprint = %s ORDER BY key",
			table(labelIndexTable), fp)) {
			index = append(index, fmt.Sprintf("%v=%v type %v", row["key"], row["val"], row["type"]))
		}
		for _, k := range slices.Sorted(maps.Keys(labels)) {
			wantIndex = append(wantIndex, fmt.Sprintf("%s=%s type %d", k, labels[k], sampleTypeMetric))
		}
		if !slices.Equal(index, wantIndex) {
			t.Errorf("%v: %s rows %v, want %v", labels, labelIndexTable, index, wantIndex)
		}

		rollup := query(t, fmt.Sprintf("SELECT toString(countMerge(count)) AS r_count, toString(sum(sum)) AS r_sum, toString(min(min)) AS r_min, "+
			"toString(max(max)) AS r_max, toString(argMaxMerge(last)) AS r_last, toString(sum(bytes)) AS r_bytes, groupUniqArray(type) AS r_types FROM %s WHERE fingerprint = %s",
			table(metricsRollupTable), fp))
		wantRollup := fmt.Sprintf("count %d, sum %s, min %s, max %s, last %s, bytes 0, types [%d]", len(s.Samples),
			formatFloat(sum), formatFloat(minV), formatFloat(maxV), formatFloat(s.Samples[len(s.Samples)-1].Value), sampleTypeMetric)
		r := rollup[0]
		if got := fmt.Sprintf("count %v, sum %v, min %v, max %v, last %v, bytes %v, types %v",
			r["r_count"], r["r_sum"], r["r_min"], r["r_max"], r["r_last"], r["r_bytes"], r["r_types"]); got != wantRollup {
			t.Errorf("%v: %s %s, want %s", labels, metricsRollupTable, got, wantRollup)
		}
	}
}

// metricSeries is one series a case should store: its labels, the metadata
// gigapipe keeps with it, and its samples.
type metricSeries struct {
	labels   map[string]string
	metadata string
	samples  []metricSample
}

// metricSample is one stored sample. trace is the sample's string column,
// where gigapipe keeps an exemplar's trace id.
type metricSample struct {
	at    uint64
	value float64
	trace string
}

// assertMetricCase waits until one case's series and samples are stored, and
// checks them against want.
func assertMetricCase(t *testing.T, run, name string, want []metricSeries) {
	t.Helper()
	total := 0
	for _, s := range want {
		total += len(s.samples)
	}
	assertMetricSeries(t, waitForCase(t, run, name, total, len(want)), want)
}

// assertMetricSeries checks that rows are exactly the series of want, in any
// order, each with its metadata and samples.
func assertMetricSeries(t *testing.T, rows []seriesRow, want []metricSeries) {
	t.Helper()
	got := map[string]seriesRow{}
	for _, r := range rows {
		got[metricLabelKey(r.labelMap(t))] = r
	}
	if len(rows) != len(want) || len(got) != len(want) {
		t.Errorf("%d %s rows with %d label sets, want %d: %+v", len(rows), seriesTable, len(got), len(want), rows)
	}
	for _, w := range want {
		r, ok := got[metricLabelKey(w.labels)]
		if !ok {
			t.Errorf("no %s row with labels %v", seriesTable, w.labels)
			continue
		}
		if r.Type != sampleTypeMetric || r.Name != "" || r.Metadata != w.metadata {
			t.Errorf("%s row %+v: want type %d, empty name, metadata %s", seriesTable, r, sampleTypeMetric, w.metadata)
		}
		var samples []sampleRow
		for _, s := range w.samples {
			samples = append(samples, sampleRow{r.Fingerprint, int64(s.at), s.value, s.trace, sampleTypeMetric})
		}
		if got := samplesWhere(t, "fingerprint = "+r.Fingerprint); !slices.Equal(got, samples) {
			t.Errorf("%v: %s rows\n got %v\nwant %v", w.labels, samplesTable, got, samples)
		}
	}
}

// metricLabelKey is a label set as one comparable string, names sorted.
func metricLabelKey(labels map[string]string) string {
	var b strings.Builder
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		fmt.Fprintf(&b, "%q=%q,", k, labels[k])
	}
	return b.String()
}

// metricMeta is the metadata column gigapipe writes for an OTLP metric
// series: its type, description and unit word.
func metricMeta(typ, help, unit string) string {
	return fmt.Sprintf(`{"type":%q,"help":%q,"unit":%q}`, typ, help, unit)
}

func metricCaseWhere(run, name string) string {
	return fmt.Sprintf("JSONExtractString(labels, %s) = %s AND JSONExtractString(labels, 'case') = %s",
		sqlString(seed.RunLabel), sqlString(run), sqlString(name))
}

func assertNoPartialSuccess(t *testing.T, resp *colmetricspb.ExportMetricsServiceResponse) {
	t.Helper()
	if !proto.Equal(resp, &colmetricspb.ExportMetricsServiceResponse{}) {
		t.Errorf("response %v, want an empty response", resp)
	}
}

// otlpSeedMetrics encodes the seed series as OTLP: one resource per pod
// (service.name the app, service.instance.id the pod), the counter as the
// cumulative monotonic sum http.requests and the memory gauge as
// process.resident_memory in bytes.
func otlpSeedMetrics(series []seed.MetricSeries, processStart uint64) *metricsv1.MetricsData {
	md := &metricsv1.MetricsData{}
	pods := map[string]*metricsv1.ScopeMetrics{}
	for _, s := range series {
		pod := s.Labels["app"] + "/" + s.Labels["pod"]
		sm, ok := pods[pod]
		if !ok {
			sm = &metricsv1.ScopeMetrics{Scope: metricScope}
			pods[pod] = sm
			md.ResourceMetrics = append(md.ResourceMetrics, &metricsv1.ResourceMetrics{
				Resource:     &resourcev1.Resource{Attributes: []*commonv1.KeyValue{metricKV("service.name", s.Labels["app"]), metricKV("service.instance.id", s.Labels["pod"])}},
				ScopeMetrics: []*metricsv1.ScopeMetrics{sm},
			})
		}
		var points []*metricsv1.NumberDataPoint
		for _, sample := range s.Samples {
			points = append(points, intPoint([]*commonv1.KeyValue{metricKV(seed.RunLabel, s.Labels[seed.RunLabel])},
				uint64(sample.Time.UnixNano()), int64(sample.Value)))
		}
		switch s.Labels["__name__"] {
		case "http_requests_total":
			for _, p := range points {
				p.StartTimeUnixNano = processStart
			}
			sm.Metrics = append(sm.Metrics, sumMetric("http.requests", "", "requests served", temporalityCumulative, true, points...))
		case "process_resident_memory_bytes":
			sm.Metrics = append(sm.Metrics, gaugeMetric("process.resident_memory", "By", "resident memory", points...))
		default:
			panic("seed: no OTLP form for " + s.Labels["__name__"])
		}
	}
	return md
}

func metricsRequest(resource []*commonv1.KeyValue, scope *commonv1.InstrumentationScope, metrics ...*metricsv1.Metric) *metricsv1.MetricsData {
	return &metricsv1.MetricsData{ResourceMetrics: []*metricsv1.ResourceMetrics{{
		Resource:     &resourcev1.Resource{Attributes: resource},
		ScopeMetrics: []*metricsv1.ScopeMetrics{{Scope: scope, Metrics: metrics}},
	}}}
}

func gaugeMetric(name, unit, help string, points ...*metricsv1.NumberDataPoint) *metricsv1.Metric {
	return &metricsv1.Metric{Name: name, Unit: unit, Description: help,
		Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: points}}}
}

func sumMetric(name, unit, help string, temporality metricsv1.AggregationTemporality, monotonic bool, points ...*metricsv1.NumberDataPoint) *metricsv1.Metric {
	return &metricsv1.Metric{Name: name, Unit: unit, Description: help,
		Data: &metricsv1.Metric_Sum{Sum: &metricsv1.Sum{AggregationTemporality: temporality, IsMonotonic: monotonic, DataPoints: points}}}
}

func intPoint(attrs []*commonv1.KeyValue, at uint64, v int64) *metricsv1.NumberDataPoint {
	return &metricsv1.NumberDataPoint{Attributes: attrs, TimeUnixNano: at, Value: &metricsv1.NumberDataPoint_AsInt{AsInt: v}}
}

// startedAt sets a cumulative or delta point's start time.
func startedAt(start uint64, p *metricsv1.NumberDataPoint) *metricsv1.NumberDataPoint {
	p.StartTimeUnixNano = start
	return p
}

// metricAttrs are a case's data point attributes: the run, the case, and
// extra.
func metricAttrs(run, name string, extra ...*commonv1.KeyValue) []*commonv1.KeyValue {
	return append([]*commonv1.KeyValue{metricKV(seed.RunLabel, run), metricKV("case", name)}, extra...)
}

func metricKV(key, value string) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: key, Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: value}}}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

const (
	otlpContentProto = "application/x-protobuf"
	otlpContentJSON  = "application/json"
)

// postOTLPMetrics sends md to /v1/metrics in contentType, requires HTTP 200
// with a response in the same content type, and returns it decoded.
func postOTLPMetrics(t *testing.T, contentType string, md *metricsv1.MetricsData) *colmetricspb.ExportMetricsServiceResponse {
	t.Helper()
	marshal, unmarshal := proto.Marshal, proto.Unmarshal
	if contentType == otlpContentJSON {
		marshal, unmarshal = protojson.Marshal, protojson.Unmarshal
	}
	body, err := marshal(md)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(baseURL()+"/v1/metrics", contentType, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != contentType {
		t.Fatalf("POST /v1/metrics (%s): status %d, content type %q, body %q", contentType, resp.StatusCode, resp.Header.Get("Content-Type"), raw)
	}
	out := &colmetricspb.ExportMetricsServiceResponse{}
	if err := unmarshal(raw, out); err != nil {
		t.Fatalf("POST /v1/metrics (%s): response %q: %v", contentType, raw, err)
	}
	return out
}

// exportOTLPMetricsGRPC sends md over OTLP/gRPC, which gigapipe serves on its
// HTTP port, and returns the response.
func exportOTLPMetricsGRPC(t *testing.T, md *metricsv1.MetricsData) *colmetricspb.ExportMetricsServiceResponse {
	t.Helper()
	u, err := url.Parse(baseURL())
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(u.Host, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := colmetricspb.NewMetricsServiceClient(conn).Export(ctx, &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: md.ResourceMetrics})
	if err != nil {
		t.Fatalf("gRPC export: %v", err)
	}
	return resp
}
