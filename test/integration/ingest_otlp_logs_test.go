//go:build integration

// Ingestion conformance for OTLP logs (M8, #924): what an OpenTelemetry
// exporter sends to /v1/logs, checked where gigapipe stores it in ClickHouse,
// the same way as the Loki push cases in ingest_loki_push_test.go: which
// tables get rows, and the fingerprint, labels, timestamps and line text in
// them.
//
// gigapipe turns a log record into a stream's labels and a line: the
// resource's, scope's and record's attributes, with the record's winning,
// plus level from the severity text and trace_id and span_id from the trace
// context. Attribute names are cleaned up into label names and values are
// written as strings.
//
// The expected values are what gigapipe stores today, measured against a real
// stack. If a case fails after an intended change, review the difference and
// edit the case by hand.
//
// Labels are compared as sets: gigapipe stores an OTLP stream's labels in no
// fixed order.

package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/test/integration/seed"
	collogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestOTLPLogsConformance(t *testing.T) {
	run := fmt.Sprintf("otlp-%d", time.Now().UnixNano())
	start := time.Now().Add(-10 * time.Minute).Truncate(time.Minute)
	at := start.Add(time.Minute)

	// The M2 seed: 4 streams, 17 lines, each stream's labels sent as its
	// resource's attributes.
	t.Run("seed", func(t *testing.T) {
		streams := seed.Default(run+"-seed", start).Logs()
		postBody(t, "/v1/logs", "application/x-protobuf", seed.OTLPLogs(streams))
		assertOTLPSeedStored(t, run+"-seed", streams)
	})

	t.Run("fingerprint is the same as for a Loki push of the same labels", func(t *testing.T) {
		// The stream pinned in the Loki push cases. A nanosecond time only
		// this run uses, so earlier runs' rows of this fixed stream don't
		// count.
		ts := time.Now().Add(-5 * time.Minute)
		text := "sent as OTLP, run " + run
		postOTLPLogs(t, otlpRequest(otlpResource(map[string]string{"app": "checkout", "case": "pinned-fingerprint", "pod": "p1"}),
			nil, &logsv1.LogRecord{TimeUnixNano: uint64(ts.UnixNano()), Body: otlpString(text)}))

		got := waitForSamples(t, fmt.Sprintf("fingerprint = %s AND timestamp_ns = %d", pinnedFingerprint, ts.UnixNano()), 1)
		if want := (sampleRow{pinnedFingerprint, ts.UnixNano(), 0, text, sampleTypeLog}); got[0] != want {
			t.Errorf("sample %+v, want %+v", got[0], want)
		}
	})

	t.Run("gRPC export stores the same series as HTTP", func(t *testing.T) {
		res := otlpCaseResource(run, "grpc")
		postOTLPLogs(t, otlpRequest(res, nil, &logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("over HTTP")}))
		exportOTLPLogsGRPC(t, otlpRequest(res, nil, &logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()) + 1, Body: otlpString("over gRPC")}))

		series := waitForCase(t, run, "grpc", 2, 1)
		if len(series) != 1 {
			t.Fatalf("%d series rows, want 1: %+v", len(series), series)
		}
		fp := series[0].Fingerprint
		got := samplesWhere(t, "fingerprint = "+fp)
		want := []sampleRow{
			{fp, at.UnixNano(), 0, "over HTTP", sampleTypeLog},
			{fp, at.UnixNano() + 1, 0, "over gRPC", sampleTypeLog},
		}
		if !slices.Equal(got, want) {
			t.Errorf("samples\n got %v\nwant %v", got, want)
		}
	})

	t.Run("record attributes win over scope and resource attributes", func(t *testing.T) {
		res := otlpCaseResource(run, "precedence")
		res.Attributes = append(res.Attributes, otlpAttr("env", otlpString("resource")), otlpAttr("resource_only", otlpString("r")))
		scope := &commonv1.InstrumentationScope{Name: "lib", Version: "1.0",
			Attributes: []*commonv1.KeyValue{otlpAttr("env", otlpString("scope")), otlpAttr("scope_only", otlpString("s"))}}
		postOTLPLogs(t, otlpRequest(res, scope, &logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x"),
			Attributes: []*commonv1.KeyValue{otlpAttr("env", otlpString("record")), otlpAttr("record_only", otlpString("x"))}}))

		// The scope's name and version are not stored.
		assertCaseLabels(t, run, "precedence", map[string]string{
			"env": "record", "resource_only": "r", "scope_only": "s", "record_only": "x", "service_name": "unknown"})
	})

	t.Run("severity text is the level label, severity number alone is not stored", func(t *testing.T) {
		postOTLPLogs(t, otlpRequest(otlpCaseResource(run, "severity-text"), nil, &logsv1.LogRecord{
			TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x"), SeverityText: "WARN", SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_WARN,
			Attributes: []*commonv1.KeyValue{otlpAttr("level", otlpString("from-attribute"))}}))
		postOTLPLogs(t, otlpRequest(otlpCaseResource(run, "severity-number"), nil, &logsv1.LogRecord{
			TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x"), SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_ERROR}))

		assertCaseLabels(t, run, "severity-text", map[string]string{"level": "WARN", "service_name": "unknown"})
		assertCaseLabels(t, run, "severity-number", map[string]string{"service_name": "unknown"})
	})

	t.Run("trace and span ids are hex labels, all-zero ids are left out", func(t *testing.T) {
		postOTLPLogs(t, otlpRequest(otlpCaseResource(run, "trace"), nil, &logsv1.LogRecord{
			TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x"),
			TraceId: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, SpanId: []byte{0xa, 0xb, 0xc, 0xd, 1, 2, 3, 4}}))
		postOTLPLogs(t, otlpRequest(otlpCaseResource(run, "trace-zero"), nil, &logsv1.LogRecord{
			TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x"), TraceId: make([]byte, 16), SpanId: make([]byte, 8)}))

		assertCaseLabels(t, run, "trace", map[string]string{
			"trace_id": "0102030405060708090a0b0c0d0e0f10", "span_id": "0a0b0c0d01020304", "service_name": "unknown"})
		assertCaseLabels(t, run, "trace-zero", map[string]string{"service_name": "unknown"})
	})

	t.Run("attribute names are cleaned up into label names", func(t *testing.T) {
		res := otlpCaseResource(run, "names")
		for _, name := range []string{"k8s.pod-name", "1abc", "héllo", "a/b c"} {
			res.Attributes = append(res.Attributes, otlpAttr(name, otlpString("v")))
		}
		postOTLPLogs(t, otlpRequest(res, nil, &logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x")}))

		assertCaseLabels(t, run, "names", map[string]string{
			"k8s_pod_name": "v", "_1abc": "v", "h_llo": "v", "a_b_c": "v", "service_name": "unknown"})
	})

	t.Run("attribute values are written as strings", func(t *testing.T) {
		res := otlpCaseResource(run, "values")
		res.Attributes = append(res.Attributes,
			otlpAttr("bool", &commonv1.AnyValue{Value: &commonv1.AnyValue_BoolValue{BoolValue: true}}),
			otlpAttr("int", &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: -42}}),
			otlpAttr("double", &commonv1.AnyValue{Value: &commonv1.AnyValue_DoubleValue{DoubleValue: 1.5}}),
			otlpAttr("big_double", &commonv1.AnyValue{Value: &commonv1.AnyValue_DoubleValue{DoubleValue: 1e21}}),
			otlpAttr("bytes", &commonv1.AnyValue{Value: &commonv1.AnyValue_BytesValue{BytesValue: []byte("hi")}}),
			otlpAttr("array", &commonv1.AnyValue{Value: &commonv1.AnyValue_ArrayValue{ArrayValue: &commonv1.ArrayValue{
				Values: []*commonv1.AnyValue{otlpString("a"), {Value: &commonv1.AnyValue_IntValue{IntValue: 1}}}}}}),
			otlpAttr("map", &commonv1.AnyValue{Value: &commonv1.AnyValue_KvlistValue{KvlistValue: &commonv1.KeyValueList{
				Values: []*commonv1.KeyValue{otlpAttr("x.y", otlpString("1")), otlpAttr("z", otlpString("2"))}}}}),
			otlpAttr("unset", &commonv1.AnyValue{}),
			otlpAttr("empty", otlpString("")),
		)
		postOTLPLogs(t, otlpRequest(res, nil, &logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x")}))

		// Arrays and maps become JSON, with array items as strings and map keys
		// cleaned up like label names. An unset or empty value is kept as an
		// empty label.
		assertCaseLabels(t, run, "values", map[string]string{
			"bool": "true", "int": "-42", "double": "1.5", "big_double": "1000000000000000000000",
			"bytes": "aGk=", "array": `["a","1"]`, "map": `{"x_y":"1","z":"2"}`,
			"unset": "", "empty": "", "service_name": "unknown"})
	})

	t.Run("bodies that are not strings", func(t *testing.T) {
		for name, body := range map[string]*commonv1.AnyValue{
			"body-int": {Value: &commonv1.AnyValue_IntValue{IntValue: 7}},
			"body-map": {Value: &commonv1.AnyValue_KvlistValue{KvlistValue: &commonv1.KeyValueList{
				Values: []*commonv1.KeyValue{otlpAttr("msg", otlpString("hi")), otlpAttr("n.v", &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 3}})}}}},
			"body-none": nil,
		} {
			postOTLPLogs(t, otlpRequest(otlpCaseResource(run, name), nil, &logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()), Body: body}))
		}
		// A map body is written as JSON with its keys cleaned up like label
		// names; no body is an empty line.
		for name, want := range map[string]string{"body-int": "7", "body-map": `{"msg":"hi","n_v":"3"}`, "body-none": ""} {
			fp := waitForCase(t, run, name, 1, 1)[0].Fingerprint
			if got := samplesWhere(t, "fingerprint = "+fp)[0].String; got != want {
				t.Errorf("%s: line %q, want %q", name, got, want)
			}
		}
	})

	t.Run("time falls back to the observed time, then to the time of ingestion", func(t *testing.T) {
		observed := at.UnixNano() + 7
		postOTLPLogs(t, otlpRequest(otlpCaseResource(run, "time-observed"), nil,
			&logsv1.LogRecord{ObservedTimeUnixNano: uint64(observed), Body: otlpString("x")}))
		// gigapipe's clock (in the stack's container) and this test's can differ
		// slightly, so the time of ingestion is checked to the minute.
		before := time.Now().Add(-time.Minute).UnixNano()
		postOTLPLogs(t, otlpRequest(otlpCaseResource(run, "time-none"), nil, &logsv1.LogRecord{Body: otlpString("x")}))
		after := time.Now().Add(time.Minute).UnixNano()

		fp := waitForCase(t, run, "time-observed", 1, 1)[0].Fingerprint
		if got := samplesWhere(t, "fingerprint = "+fp)[0].TimestampNs; got != observed {
			t.Errorf("time-observed: timestamp %d, want the observed time %d", got, observed)
		}
		fp = waitForCase(t, run, "time-none", 1, 1)[0].Fingerprint
		if got := samplesWhere(t, "fingerprint = "+fp)[0].TimestampNs; got < before || got > after {
			t.Errorf("time-none: timestamp %d, want the time of ingestion, between %d and %d", got, before, after)
		}
	})

	t.Run("service_name is service.name, app, or unknown", func(t *testing.T) {
		withAttr := func(name, key, value string) *resourcev1.Resource {
			r := otlpCaseResource(run, name)
			r.Attributes = append(r.Attributes, otlpAttr(key, otlpString(value)))
			return r
		}
		for _, r := range []*resourcev1.Resource{
			withAttr("svc-name", "service.name", "shop"),
			withAttr("svc-app", "app", "checkout"),
			otlpCaseResource(run, "svc-none"),
		} {
			postOTLPLogs(t, otlpRequest(r, nil, &logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x")}))
		}
		// service.name is cleaned up into service_name, which is then kept.
		assertCaseLabels(t, run, "svc-name", map[string]string{"service_name": "shop"})
		assertCaseLabels(t, run, "svc-app", map[string]string{"app": "checkout", "service_name": "checkout"})
		assertCaseLabels(t, run, "svc-none", map[string]string{"service_name": "unknown"})
	})

	t.Run("records with different attributes are different streams", func(t *testing.T) {
		postOTLPLogs(t, otlpRequest(otlpCaseResource(run, "two-records"), nil,
			&logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("first")},
			&logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()) + 1, Body: otlpString("second"),
				Attributes: []*commonv1.KeyValue{otlpAttr("extra", otlpString("1"))}}))

		series := waitForCase(t, run, "two-records", 2, 2)
		lines := map[string]string{}
		for _, s := range series {
			labels := s.labelMap(t)
			delete(labels, seed.RunLabel)
			delete(labels, "case")
			lines[fmt.Sprint(labels)] = samplesWhere(t, "fingerprint = "+s.Fingerprint)[0].String
		}
		want := map[string]string{
			fmt.Sprint(map[string]string{"service_name": "unknown"}):               "first",
			fmt.Sprint(map[string]string{"extra": "1", "service_name": "unknown"}): "second",
		}
		if !maps.Equal(lines, want) {
			t.Errorf("line by labels %v, want %v", lines, want)
		}
	})

	t.Run("a JSON body is answered with HTTP 500 and nothing is stored", func(t *testing.T) {
		body, err := protojson.Marshal(otlpRequest(otlpCaseResource(run, "json"), nil,
			&logsv1.LogRecord{TimeUnixNano: uint64(at.UnixNano()), Body: otlpString("x")}))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.Post(baseURL()+"/v1/logs", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusInternalServerError {
			t.Errorf("status %d, body %q; want 500", resp.StatusCode, raw)
		}
		// The protobuf request above it in this run is stored by now, so a
		// JSON request that was stored would be too.
		waitForCase(t, run, "two-records", 2, 2)
		if got := seriesWhere(t, otlpCaseWhere(run, "json")); len(got) != 0 {
			t.Errorf("JSON request stored %d series rows, want none: %+v", len(got), got)
		}
	})
}

// assertOTLPSeedStored checks the seed's streams the way assertSeedStored
// checks a Loki push, comparing labels as sets: one series row per stream and
// day, the lines in samples_v3, one label index row per label, and the 15s
// rollup's line and byte counts.
func assertOTLPSeedStored(t *testing.T, run string, streams []seed.LogStream) {
	t.Helper()
	total, seriesRows := 0, 0
	for _, s := range streams {
		total += len(s.Lines)
		seriesRows += len(days(s.Lines))
	}
	runFilter := fmt.Sprintf("JSONExtractString(labels, %s) = %s", sqlString(seed.RunLabel), sqlString(run))
	waitForSamples(t, fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM %s WHERE %s)", table(seriesTable), runFilter), total)

	rows := waitForSeries(t, runFilter, seriesRows)
	for _, s := range streams {
		want := maps.Clone(s.Labels)
		want["service_name"] = s.Labels["app"]
		var mine []seriesRow
		for _, r := range rows {
			if maps.Equal(r.labelMap(t), want) {
				mine = append(mine, r)
			}
		}
		if len(mine) == 0 {
			t.Errorf("no %s row with labels %v", seriesTable, want)
			continue
		}
		fp := mine[0].Fingerprint
		var dates []string
		for _, r := range mine {
			dates = append(dates, r.Date)
			if r.Fingerprint != fp || r.Type != sampleTypeLog || r.Name != "" || r.Metadata != "" {
				t.Errorf("%s row %+v: want fingerprint %s, type %d, empty name and metadata", seriesTable, r, fp, sampleTypeLog)
			}
		}
		if wantDates := days(s.Lines); !slices.Equal(dates, wantDates) {
			t.Errorf("%v: dates %v, want %v", want, dates, wantDates)
		}

		var wantSamples []sampleRow
		textBytes := 0
		for _, l := range s.Lines {
			wantSamples = append(wantSamples, sampleRow{fp, l.Time.UnixNano(), 0, l.Text, sampleTypeLog})
			textBytes += len(l.Text)
		}
		if got := samplesWhere(t, "fingerprint = "+fp); !slices.Equal(got, wantSamples) {
			t.Errorf("%v: %s rows\n got %v\nwant %v", want, samplesTable, got, wantSamples)
		}

		var index, wantIndex []string
		for _, row := range query(t, fmt.Sprintf("SELECT DISTINCT key, val, type FROM %s WHERE fingerprint = %s ORDER BY key",
			table(labelIndexTable), fp)) {
			index = append(index, fmt.Sprintf("%v=%v type %v", row["key"], row["val"], row["type"]))
		}
		for _, k := range slices.Sorted(maps.Keys(want)) {
			wantIndex = append(wantIndex, fmt.Sprintf("%s=%s type %d", k, want[k], sampleTypeLog))
		}
		if !slices.Equal(index, wantIndex) {
			t.Errorf("%v: %s rows %v, want %v", want, labelIndexTable, index, wantIndex)
		}

		rollup := query(t, fmt.Sprintf("SELECT toString(countMerge(count)) AS lines, toString(sum(bytes)) AS bytes, groupUniqArray(type) AS types FROM %s WHERE fingerprint = %s",
			table(logsRollupTable), fp))
		wantRollup := fmt.Sprintf("lines %d, bytes %d, types [%d]", len(s.Lines), textBytes, sampleTypeLog)
		if got := fmt.Sprintf("lines %v, bytes %v, types %v", rollup[0]["lines"], rollup[0]["bytes"], rollup[0]["types"]); got != wantRollup {
			t.Errorf("%v: %s %s, want %s", want, logsRollupTable, got, wantRollup)
		}
	}
}

// assertCaseLabels waits for a case's one line and checks its stream's labels:
// want plus the run and case labels, nothing else.
func assertCaseLabels(t *testing.T, run, name string, want map[string]string) {
	t.Helper()
	series := waitForCase(t, run, name, 1, 1)
	if len(series) != 1 {
		t.Fatalf("%s: %d series rows, want 1: %+v", name, len(series), series)
	}
	want = maps.Clone(want)
	want[seed.RunLabel] = run
	want["case"] = name
	if got := series[0].labelMap(t); !maps.Equal(got, want) {
		t.Errorf("%s: labels %v, want %v", name, got, want)
	}
}

func otlpCaseWhere(run, name string) string {
	return fmt.Sprintf("JSONExtractString(labels, %s) = %s AND JSONExtractString(labels, 'case') = %s",
		sqlString(seed.RunLabel), sqlString(run), sqlString(name))
}

// otlpCaseResource is a resource with only the run and case labels.
func otlpCaseResource(run, name string) *resourcev1.Resource {
	return otlpResource(map[string]string{seed.RunLabel: run, "case": name})
}

// otlpResource is a resource whose attributes are labels, in name order.
func otlpResource(labels map[string]string) *resourcev1.Resource {
	r := &resourcev1.Resource{}
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		r.Attributes = append(r.Attributes, otlpAttr(k, otlpString(labels[k])))
	}
	return r
}

// otlpRequest is one resource with one scope holding records.
func otlpRequest(res *resourcev1.Resource, scope *commonv1.InstrumentationScope, records ...*logsv1.LogRecord) *logsv1.LogsData {
	return &logsv1.LogsData{ResourceLogs: []*logsv1.ResourceLogs{{
		Resource:  res,
		ScopeLogs: []*logsv1.ScopeLogs{{Scope: scope, LogRecords: records}},
	}}}
}

func otlpString(s string) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: s}}
}

func otlpAttr(key string, v *commonv1.AnyValue) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: key, Value: v}
}

func postOTLPLogs(t *testing.T, req *logsv1.LogsData) {
	t.Helper()
	raw, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	postBody(t, "/v1/logs", "application/x-protobuf", raw)
}

// exportOTLPLogsGRPC sends req over OTLP/gRPC, which gigapipe serves on its
// HTTP port.
func exportOTLPLogsGRPC(t *testing.T, req *logsv1.LogsData) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := collogsv1.NewLogsServiceClient(conn).Export(ctx, &collogsv1.ExportLogsServiceRequest{ResourceLogs: req.ResourceLogs}); err != nil {
		t.Fatalf("gRPC export: %v", err)
	}
}
