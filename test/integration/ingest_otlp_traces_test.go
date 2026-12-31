//go:build integration

// Ingestion conformance for OTLP traces (M8, #924): what an OpenTelemetry
// exporter sends to /v1/traces, checked where gigapipe stores it in
// ClickHouse, the way the log cases in ingest_loki_push_test.go are.
//
// gigapipe writes one tempo_traces row per span, holding the span itself as
// protobuf, and one tempo_traces_attrs_gin row per searchable attribute,
// from which a materialized view fills tempo_traces_kv. The searchable
// attributes are the span's and its resource's, plus name, status and kind,
// and the service names gigapipe resolves: service.name and
// remoteService.name.
//
// The expected values are what gigapipe stores today, measured against a real
// stack. If a case fails after an intended change, review the difference and
// edit the case by hand.

package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/test/integration/seed"
	coltracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Where gigapipe stores traces today.
const (
	spansTable     = "tempo_traces"           // one row per span
	spanAttrsTable = "tempo_traces_attrs_gin" // one row per searchable attribute
	spanKVTable    = "tempo_traces_kv"        // attribute values, filled by a materialized view
)

// payloadTypeOTLP is the payload_type of a span stored as OTLP protobuf.
const payloadTypeOTLP = 2

// noServiceName is the service of a span whose service gigapipe can't resolve.
const noServiceName = "OTLPResourceNoServiceName"

func TestOTLPTracesConformance(t *testing.T) {
	run := fmt.Sprintf("otlp-traces-%d", time.Now().UnixNano())
	start := time.Now().Add(-10 * time.Minute).Truncate(time.Minute)
	at := start.Add(time.Minute)

	// newSpan is a 25ms server span whose trace and span ids are derived from
	// name, so each case has its own trace.
	newSpan := func(name string) *tracev1.Span {
		return &tracev1.Span{
			TraceId: runID(run, name, 16), SpanId: runID(run, name+"/span", 8), Name: "op " + name,
			Kind: tracev1.Span_SPAN_KIND_SERVER, StartTimeUnixNano: uint64(at.UnixNano()), EndTimeUnixNano: uint64(at.Add(25 * time.Millisecond).UnixNano()),
		}
	}
	// runResource is a resource with the run label and attrs.
	runResource := func(attrs ...*commonv1.KeyValue) *resourcev1.Resource {
		return &resourcev1.Resource{Attributes: append([]*commonv1.KeyValue{traceKV(seed.RunLabel, traceString(run))}, attrs...)}
	}

	// The M2 seed: 3 traces of 3 spans, each with service.name, k8s.pod.name
	// and the run label as resource attributes.
	t.Run("seed", func(t *testing.T) {
		fixture := seed.Default(run+"-seed", start)
		traces := fixture.Traces()
		postBody(t, "/v1/traces", "application/x-protobuf", fixture.OTLPTraces(traces))
		for _, tr := range traces {
			rows := waitForSpans(t, tr.ID, len(tr.Spans))
			for _, sp := range tr.Spans {
				row, ok := rows[hex.EncodeToString(sp.ID)]
				if !ok {
					t.Errorf("trace %x: no %s row for span %x", tr.ID, spansTable, sp.ID)
					continue
				}
				want := spanRow{
					ParentID: hex.EncodeToString(sp.ParentID), Name: sp.Name, StartNs: sp.Start.UnixNano(),
					DurationNs: sp.End.Sub(sp.Start).Nanoseconds(), Service: sp.Service, PayloadType: payloadTypeOTLP,
				}
				if got := row.withoutPayload(); got != want {
					t.Errorf("span %x: %s row %+v, want %+v", sp.ID, spansTable, got, want)
				}

				// The stored span is the one sent, with the resource's
				// attributes and remoteService.name appended.
				sent := &tracev1.Span{TraceId: tr.ID, SpanId: sp.ID, ParentSpanId: sp.ParentID, Name: sp.Name, Kind: sp.Kind,
					StartTimeUnixNano: uint64(sp.Start.UnixNano()), EndTimeUnixNano: uint64(sp.End.UnixNano())}
				for _, k := range slices.Sorted(maps.Keys(sp.Attributes)) {
					sent.Attributes = append(sent.Attributes, traceKV(k, traceString(sp.Attributes[k])))
				}
				sent.Attributes = append(sent.Attributes,
					traceKV("service.name", traceString(sp.Service)), traceKV("k8s.pod.name", traceString(sp.Pod)),
					traceKV(seed.RunLabel, traceString(fixture.Run)), traceKV("remoteService.name", traceString(sp.Service)))
				if !proto.Equal(row.Payload, sent) {
					t.Errorf("span %x: stored span\n got %v\nwant %v", sp.ID, row.Payload, sent)
				}

				wantAttrs := map[string]string{
					"service.name": sp.Service, "remoteService.name": sp.Service, "k8s.pod.name": sp.Pod,
					seed.RunLabel: fixture.Run, "name": sp.Name, "kind": kindName(sp.Kind), "status": "unset",
				}
				maps.Copy(wantAttrs, sp.Attributes)
				if got := spanAttrs(t, tr.ID, sp.ID, sp.Start.UnixNano(), wantAttrs); !maps.Equal(got, wantAttrs) {
					t.Errorf("span %x: %s\n got %v\nwant %v", sp.ID, spanAttrsTable, got, wantAttrs)
				}
			}
		}
		// The materialized view copies every attribute value into the kv table.
		kv := query(t, fmt.Sprintf("SELECT DISTINCT key FROM %s WHERE val = %s", table(spanKVTable), sqlString(fixture.Run)))
		if len(kv) != 1 || kv[0]["key"] != seed.RunLabel {
			t.Errorf("%s rows for the run label value: %v, want one with key %s", spanKVTable, kv, seed.RunLabel)
		}
	})

	t.Run("gRPC export stores the same span as HTTP", func(t *testing.T) {
		viaHTTP, viaGRPC := newSpan("http"), newSpan("grpc")
		postTracesData(t, otlpTraces(runResource(traceKV("service.name", traceString("shop"))), nil, viaHTTP))
		exportOTLPTracesGRPC(t, otlpTraces(runResource(traceKV("service.name", traceString("shop"))), nil, viaGRPC))

		for name, sp := range map[string]*tracev1.Span{"http": viaHTTP, "grpc": viaGRPC} {
			row := waitForSpans(t, sp.TraceId, 1)[hex.EncodeToString(sp.SpanId)]
			want := spanRow{Name: "op " + name, StartNs: at.UnixNano(), DurationNs: (25 * time.Millisecond).Nanoseconds(), Service: "shop", PayloadType: payloadTypeOTLP}
			if got := row.withoutPayload(); got != want {
				t.Errorf("%s: %s row %+v, want %+v", name, spansTable, got, want)
			}
		}
	})

	t.Run("service name comes from the first resolvable attribute", func(t *testing.T) {
		cases := map[string]struct {
			attrs   []*commonv1.KeyValue
			service string
		}{
			"service.name":            {[]*commonv1.KeyValue{traceKV("service.name", traceString("shop"))}, "shop"},
			"faas.name":               {[]*commonv1.KeyValue{traceKV("faas.name", traceString("fn"))}, "fn"},
			"k8s.deployment.name":     {[]*commonv1.KeyValue{traceKV("k8s.deployment.name", traceString("deploy"))}, "deploy"},
			"process.executable.name": {[]*commonv1.KeyValue{traceKV("process.executable.name", traceString("exe"))}, "exe"},
			"none":                    {nil, noServiceName},
		}
		spans := map[string]*tracev1.Span{}
		for name, c := range cases {
			spans[name] = newSpan("svc-" + name)
			postTracesData(t, otlpTraces(runResource(c.attrs...), nil, spans[name]))
		}
		for name, c := range cases {
			sp := spans[name]
			if got := waitForSpans(t, sp.TraceId, 1)[hex.EncodeToString(sp.SpanId)].Service; got != c.service {
				t.Errorf("%s: service_name %q, want %q", name, got, c.service)
			}
			// remoteService.name is the span's own service, or empty.
			remote := c.service
			if name == "none" {
				remote = ""
			}
			got := spanAttrs(t, sp.TraceId, sp.SpanId, at.UnixNano(), nil)
			if got["service.name"] != c.service || got["remoteService.name"] != remote {
				t.Errorf("%s: service.name %q, remoteService.name %q, want %q and %q", name, got["service.name"], got["remoteService.name"], c.service, remote)
			}
		}
	})

	t.Run("service name edge cases", func(t *testing.T) {
		// peer.service names the remote service by OTel convention.
		peer := newSpan("peer")
		peer.Attributes = []*commonv1.KeyValue{traceKV("peer.service", traceString("db"))}
		// An empty service.name ahead of a usable faas.name.
		empty := newSpan("empty-service")
		// service.name on both the span and its resource.
		both := newSpan("span-and-resource")
		both.Attributes = []*commonv1.KeyValue{traceKV("service.name", traceString("from-span"))}
		postTracesData(t, otlpTraces(runResource(traceKV("service.name", traceString("shop"))), nil, peer))
		postTracesData(t, otlpTraces(runResource(traceKV("service.name", traceString("")), traceKV("faas.name", traceString("fn"))), nil, empty))
		postTracesData(t, otlpTraces(runResource(traceKV("service.name", traceString("from-resource"))), nil, both))

		for name, c := range map[string]struct {
			span                    *tracev1.Span
			service, remote, column string
		}{
			// remoteService.name is the span's own service, not peer.service.
			"peer.service": {peer, "shop", "shop", "shop"},
			// The empty service.name is kept, not skipped for faas.name.
			"empty service.name": {empty, "", "fn", ""},
			// The resource's service.name wins, and the span's becomes
			// remoteService.name.
			"span and resource": {both, "from-resource", "from-span", "from-resource"},
		} {
			sp := c.span
			if got := waitForSpans(t, sp.TraceId, 1)[hex.EncodeToString(sp.SpanId)].Service; got != c.column {
				t.Errorf("%s: service_name %q, want %q", name, got, c.column)
			}
			got := spanAttrs(t, sp.TraceId, sp.SpanId, at.UnixNano(), nil)
			if got["service.name"] != c.service || got["remoteService.name"] != c.remote {
				t.Errorf("%s: service.name %q, remoteService.name %q, want %q and %q", name, got["service.name"], got["remoteService.name"], c.service, c.remote)
			}
		}
	})

	t.Run("resource attributes win over span attributes, scope attributes are not stored", func(t *testing.T) {
		sp := newSpan("precedence")
		sp.Attributes = []*commonv1.KeyValue{traceKV("env", traceString("span")), traceKV("span_only", traceString("x"))}
		scope := &commonv1.InstrumentationScope{Name: "lib", Version: "1",
			Attributes: []*commonv1.KeyValue{traceKV("env", traceString("scope")), traceKV("scope_only", traceString("s"))}}
		postTracesData(t, otlpTraces(runResource(traceKV("env", traceString("resource"))), scope, sp))

		waitForSpans(t, sp.TraceId, 1)
		want := map[string]string{"env": "resource", "span_only": "x", seed.RunLabel: run, "name": "op precedence",
			"kind": "server", "status": "unset", "service.name": noServiceName, "remoteService.name": ""}
		if got := spanAttrs(t, sp.TraceId, sp.SpanId, at.UnixNano(), want); !maps.Equal(got, want) {
			t.Errorf("attributes\n got %v\nwant %v", got, want)
		}
	})

	t.Run("status and kind", func(t *testing.T) {
		cases := map[string]struct {
			status *tracev1.Status
			kind   tracev1.Span_SpanKind
			want   [2]string
		}{
			"error":       {&tracev1.Status{Code: tracev1.Status_STATUS_CODE_ERROR, Message: "boom"}, tracev1.Span_SPAN_KIND_CLIENT, [2]string{"error", "client"}},
			"ok":          {&tracev1.Status{Code: tracev1.Status_STATUS_CODE_OK}, tracev1.Span_SPAN_KIND_PRODUCER, [2]string{"ok", "producer"}},
			"consumer":    {nil, tracev1.Span_SPAN_KIND_CONSUMER, [2]string{"unset", "consumer"}},
			"unspecified": {nil, tracev1.Span_SPAN_KIND_UNSPECIFIED, [2]string{"unset", "internal"}},
		}
		spans := map[string]*tracev1.Span{}
		for name, c := range cases {
			sp := newSpan("status-" + name)
			sp.Status, sp.Kind = c.status, c.kind
			spans[name] = sp
			postTracesData(t, otlpTraces(runResource(), nil, sp))
		}
		for name, c := range cases {
			sp := spans[name]
			waitForSpans(t, sp.TraceId, 1)
			got := spanAttrs(t, sp.TraceId, sp.SpanId, at.UnixNano(), nil)
			if [2]string{got["status"], got["kind"]} != c.want {
				t.Errorf("%s: status %q, kind %q, want %v", name, got["status"], got["kind"], c.want)
			}
		}
	})

	t.Run("attribute values in the search index", func(t *testing.T) {
		sp := newSpan("values")
		sp.Attributes = []*commonv1.KeyValue{
			traceKV("bool", &commonv1.AnyValue{Value: &commonv1.AnyValue_BoolValue{BoolValue: true}}),
			traceKV("int", &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: -42}}),
			traceKV("double", &commonv1.AnyValue{Value: &commonv1.AnyValue_DoubleValue{DoubleValue: 1.5}}),
			traceKV("big_double", &commonv1.AnyValue{Value: &commonv1.AnyValue_DoubleValue{DoubleValue: 1e21}}),
			traceKV("bytes", &commonv1.AnyValue{Value: &commonv1.AnyValue_BytesValue{BytesValue: []byte("hi")}}),
			traceKV("array", &commonv1.AnyValue{Value: &commonv1.AnyValue_ArrayValue{ArrayValue: &commonv1.ArrayValue{
				Values: []*commonv1.AnyValue{traceString("a"), {Value: &commonv1.AnyValue_IntValue{IntValue: 1}}}}}}),
			traceKV("map", &commonv1.AnyValue{Value: &commonv1.AnyValue_KvlistValue{KvlistValue: &commonv1.KeyValueList{
				Values: []*commonv1.KeyValue{traceKV("x.y", traceString("1"))}}}}),
			traceKV("k8s.pod-name", traceString("p1")),
			traceKV("empty", traceString("")),
		}
		postTracesData(t, otlpTraces(runResource(), nil, sp))

		// Doubles have six decimals; a map is flattened into dotted keys;
		// names are kept as sent; bytes and arrays are not in the index.
		row := waitForSpans(t, sp.TraceId, 1)[hex.EncodeToString(sp.SpanId)]
		want := map[string]string{
			"bool": "true", "int": "-42", "double": "1.500000", "big_double": "1000000000000000000000.000000",
			"map.x.y": "1", "k8s.pod-name": "p1", "empty": "",
			seed.RunLabel: run, "name": "op values", "kind": "server", "status": "unset", "service.name": noServiceName, "remoteService.name": "",
		}
		if got := spanAttrs(t, sp.TraceId, sp.SpanId, at.UnixNano(), want); !maps.Equal(got, want) {
			t.Errorf("attributes\n got %v\nwant %v", got, want)
		}
		// The stored span keeps every attribute as sent.
		for _, a := range sp.Attributes {
			if !slices.ContainsFunc(row.Payload.Attributes, func(kv *commonv1.KeyValue) bool { return proto.Equal(kv, a) }) {
				t.Errorf("stored span lacks attribute %v", a)
			}
		}
	})

	t.Run("parent, duration, events and links", func(t *testing.T) {
		child := newSpan("child")
		child.ParentSpanId = []byte{1, 2, 3, 4, 5, 6, 7, 8}
		backwards := newSpan("end-before-start")
		backwards.EndTimeUnixNano = backwards.StartTimeUnixNano - 1000
		events := newSpan("events-links")
		events.Events = []*tracev1.Span_Event{{Name: "evt", TimeUnixNano: events.StartTimeUnixNano + 5,
			Attributes: []*commonv1.KeyValue{traceKV("event_attr", traceString("1"))}}}
		events.Links = []*tracev1.Span_Link{{TraceId: runID(run, "linked", 16), SpanId: runID(run, "linked/span", 8)}}
		postTracesData(t, otlpTraces(runResource(), nil, child, backwards, events))

		if got := waitForSpans(t, child.TraceId, 1)[hex.EncodeToString(child.SpanId)].ParentID; got != "0102030405060708" {
			t.Errorf("child: parent_id %s, want 0102030405060708", got)
		}
		// An end before the start is a duration of 0.
		if got := waitForSpans(t, backwards.TraceId, 1)[hex.EncodeToString(backwards.SpanId)].DurationNs; got != 0 {
			t.Errorf("end before start: duration_ns %d, want 0", got)
		}
		// Events and links are kept in the stored span, not in the index.
		row := waitForSpans(t, events.TraceId, 1)[hex.EncodeToString(events.SpanId)]
		if !proto.Equal(&tracev1.Span{Events: row.Payload.Events, Links: row.Payload.Links}, &tracev1.Span{Events: events.Events, Links: events.Links}) {
			t.Errorf("stored events %v and links %v, want %v and %v", row.Payload.Events, row.Payload.Links, events.Events, events.Links)
		}
		if got := spanAttrs(t, events.TraceId, events.SpanId, at.UnixNano(), nil); got["event_attr"] != "" {
			t.Errorf("event attribute in the index: %v", got)
		}
	})

	t.Run("a span without a resource, or a JSON body, is answered with HTTP 500 and nothing is stored", func(t *testing.T) {
		noResource, asJSON := newSpan("no-resource"), newSpan("json")
		raw, err := proto.Marshal(&tracev1.TracesData{ResourceSpans: []*tracev1.ResourceSpans{{
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{noResource}}}}}})
		if err != nil {
			t.Fatal(err)
		}
		body, err := protojson.Marshal(otlpTraces(runResource(), nil, asJSON))
		if err != nil {
			t.Fatal(err)
		}
		for name, req := range map[string]struct {
			contentType string
			body        []byte
		}{"no resource": {"application/x-protobuf", raw}, "JSON": {"application/json", body}} {
			resp, err := http.Post(baseURL()+"/v1/traces", req.contentType, bytes.NewReader(req.body))
			if err != nil {
				t.Fatal(err)
			}
			got, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusInternalServerError {
				t.Errorf("%s: status %d, body %q; want 500", name, resp.StatusCode, got)
			}
		}
		// A span sent after them is stored by now, so theirs would be too.
		after := newSpan("after-the-500s")
		postTracesData(t, otlpTraces(runResource(), nil, after))
		waitForSpans(t, after.TraceId, 1)
		for _, id := range [][]byte{noResource.TraceId, asJSON.TraceId} {
			if got := spanRows(t, id); len(got) != 0 {
				t.Errorf("trace %x: %d spans stored, want none", id, len(got))
			}
		}
	})
}

// spanRow is a tempo_traces row, with its payload decoded.
type spanRow struct {
	ParentID    string
	Name        string
	StartNs     int64
	DurationNs  int64
	Service     string
	PayloadType int
	Payload     *tracev1.Span
}

func (r spanRow) withoutPayload() spanRow {
	r.Payload = nil
	return r
}

// spanRows reads a trace's tempo_traces rows, by span id in hex.
func spanRows(t *testing.T, traceID []byte) map[string]spanRow {
	t.Helper()
	out := map[string]spanRow{}
	for _, r := range query(t, fmt.Sprintf("SELECT lower(hex(span_id)) AS span, lower(hex(parent_id)) AS parent, name, toString(timestamp_ns) AS ts, toString(duration_ns) AS dur, service_name, payload_type, hex(payload) AS payload FROM %s WHERE trace_id = unhex(%s)",
		table(spansTable), sqlString(hex.EncodeToString(traceID)))) {
		raw, err := hex.DecodeString(fmt.Sprint(r["payload"]))
		if err != nil {
			t.Fatalf("span %v: payload: %v", r["span"], err)
		}
		payload := &tracev1.Span{}
		if err := proto.Unmarshal(raw, payload); err != nil {
			t.Fatalf("span %v: payload is not an OTLP span: %v", r["span"], err)
		}
		var ts, dur int64
		fmt.Sscan(fmt.Sprint(r["ts"]), &ts)
		fmt.Sscan(fmt.Sprint(r["dur"]), &dur)
		ptype, _ := r["payload_type"].(float64)
		span := fmt.Sprint(r["span"])
		if _, dup := out[span]; dup {
			t.Errorf("span %s stored twice", span)
		}
		out[span] = spanRow{fmt.Sprint(r["parent"]), fmt.Sprint(r["name"]), ts, dur, fmt.Sprint(r["service_name"]), int(ptype), payload}
	}
	return out
}

// waitForSpans waits until a trace has want spans stored, since gigapipe
// inserts asynchronously, and returns them.
func waitForSpans(t *testing.T, traceID []byte, want int) map[string]spanRow {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := spanRows(t, traceID)
		if len(got) == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 30s trace %x has %d spans in %s, want %d", traceID, len(got), spansTable, want)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// spanAttrs reads a span's rows in the attribute index as key=value, checking
// each row's day and start time. When want is set, it waits for that many
// keys, since the index is written separately from the spans.
func spanAttrs(t *testing.T, traceID, spanID []byte, startNs int64, want map[string]string) map[string]string {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := map[string]string{}
		for _, r := range query(t, fmt.Sprintf("SELECT key, val, toString(date) AS date, toString(timestamp_ns) AS ts FROM %s WHERE trace_id = unhex(%s) AND span_id = unhex(%s)",
			table(spanAttrsTable), sqlString(hex.EncodeToString(traceID)), sqlString(hex.EncodeToString(spanID)))) {
			key := fmt.Sprint(r["key"])
			if _, dup := got[key]; dup {
				t.Errorf("span %x: key %s indexed twice", spanID, key)
			}
			got[key] = fmt.Sprint(r["val"])
			if r["date"] != day(time.Unix(0, startNs)) || r["ts"] != fmt.Sprint(startNs) {
				t.Errorf("span %x: %s row for %s on %v at %v, want %s at %d", spanID, spanAttrsTable, key, r["date"], r["ts"], day(time.Unix(0, startNs)), startNs)
			}
		}
		if len(got) >= len(want) || time.Now().After(deadline) {
			return got
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// kindName is the kind attribute gigapipe indexes for a span kind.
func kindName(k tracev1.Span_SpanKind) string {
	switch k {
	case tracev1.Span_SPAN_KIND_UNSPECIFIED, tracev1.Span_SPAN_KIND_INTERNAL:
		return "internal"
	}
	return strings.ToLower(strings.TrimPrefix(k.String(), "SPAN_KIND_"))
}

// runID is a size-byte id unique to the run and name.
func runID(run, name string, size int) []byte {
	sum := sha256.Sum256([]byte(run + "/" + name))
	return sum[:size]
}

// otlpTraces is one resource with one scope holding spans.
func otlpTraces(res *resourcev1.Resource, scope *commonv1.InstrumentationScope, spans ...*tracev1.Span) *tracev1.TracesData {
	return &tracev1.TracesData{ResourceSpans: []*tracev1.ResourceSpans{{
		Resource:   res,
		ScopeSpans: []*tracev1.ScopeSpans{{Scope: scope, Spans: spans}},
	}}}
}

// postTracesData sends req to /v1/traces as protobuf, with postOTLPTraces
// (traces_roundtrip_test.go).
func postTracesData(t *testing.T, req *tracev1.TracesData) {
	t.Helper()
	raw, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	postOTLPTraces(t, raw)
}

// exportOTLPTracesGRPC sends req over OTLP/gRPC, which gigapipe serves on its
// HTTP port.
func exportOTLPTracesGRPC(t *testing.T, req *tracev1.TracesData) {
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
	if _, err := coltracev1.NewTraceServiceClient(conn).Export(ctx, &coltracev1.ExportTraceServiceRequest{ResourceSpans: req.ResourceSpans}); err != nil {
		t.Fatalf("gRPC export: %v", err)
	}
}

func traceString(s string) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: s}}
}

func traceKV(key string, v *commonv1.AnyValue) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: key, Value: v}
}
