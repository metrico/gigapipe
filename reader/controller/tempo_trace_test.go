package controller

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/metrico/qryn/v5/reader/model"
	v1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const testTraceID = "0123456789abcdef0123456789abcdef"

type fakeTempoTrace struct {
	model.ITempoService
	spans          []*model.SpanResponse
	startNS, endNS int64
}

func (f *fakeTempoTrace) Query(_ context.Context, startNS int64, endNS int64, _ []byte, _ bool) (chan *model.SpanResponse, error) {
	f.startNS, f.endNS = startNS, endNS
	ch := make(chan *model.SpanResponse, len(f.spans))
	for _, s := range f.spans {
		ch <- s
	}
	close(ch)
	return ch, nil
}

func oneSpanTrace() *fakeTempoTrace {
	traceID, _ := hex.DecodeString(testTraceID)
	return &fakeTempoTrace{spans: []*model.SpanResponse{{
		ServiceName: "checkout",
		Span: &v1.Span{
			TraceId:           traceID,
			SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, 8},
			Name:              "GET /cart",
			StartTimeUnixNano: 1_000_000_000,
			EndTimeUnixNano:   2_000_000_000,
		},
	}}}
}

// getTrace routes target through the same patterns the router registers, so
// that the traceId path value is set.
func getTrace(svc model.ITempoService, target, accept string) *httptest.ResponseRecorder {
	ctrl := &TempoController{Service: svc}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/traces/{traceId}", ctrl.Trace)
	mux.HandleFunc("GET /api/traces/{traceId}/json", ctrl.Trace)
	mux.HandleFunc("GET /api/v2/traces/{traceId}", ctrl.TraceV2)
	req := httptest.NewRequest(http.MethodGet, target, nil)
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	return w
}

func jsonSpans(t *testing.T, resourceSpans any, scopeKey string) []any {
	t.Helper()
	rs, ok := resourceSpans.([]any)
	if !ok || len(rs) != 1 {
		t.Fatalf("resourceSpans = %v, want one entry", resourceSpans)
	}
	scopes, ok := rs[0].(map[string]any)[scopeKey].([]any)
	if !ok || len(scopes) != 1 {
		t.Fatalf("%s = %v, want one entry", scopeKey, rs[0])
	}
	spans, _ := scopes[0].(map[string]any)["spans"].([]any)
	return spans
}

func TestTraceV2JSONEnvelope(t *testing.T) {
	w := getTrace(oneSpanTrace(), "/api/v2/traces/"+testTraceID, "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", w.Code, w.Body)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, w.Body)
	}
	if len(body) != 2 {
		t.Fatalf("top-level keys = %v, want trace and metrics (a complete trace has no status)", body)
	}
	if m, ok := body["metrics"].(map[string]any); !ok || len(m) != 0 {
		t.Fatalf("metrics = %v, want an empty object", body["metrics"])
	}
	trace, ok := body["trace"].(map[string]any)
	if !ok {
		t.Fatalf("trace = %v, want an object", body["trace"])
	}
	spans := jsonSpans(t, trace["resourceSpans"], "scopeSpans")
	if len(spans) != 1 || spans[0].(map[string]any)["name"] != "GET /cart" {
		t.Fatalf("spans = %v", spans)
	}
}

func TestTraceV1JSONUnchanged(t *testing.T) {
	for _, target := range []string{"/api/traces/" + testTraceID, "/api/traces/" + testTraceID + "/json"} {
		w := getTrace(oneSpanTrace(), target, "")
		if w.Code != http.StatusOK {
			t.Fatalf("%s: status = %d", target, w.Code)
		}
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s: invalid JSON: %v", target, err)
		}
		if _, ok := body["trace"]; ok {
			t.Fatalf("%s: v1 must not use the v2 envelope", target)
		}
		spans := jsonSpans(t, body["resourceSpans"], "instrumentationLibrarySpans")
		if len(spans) != 1 {
			t.Fatalf("%s: spans = %v", target, spans)
		}
	}
}

func TestTraceProtobuf(t *testing.T) {
	v1Resp := getTrace(oneSpanTrace(), "/api/traces/"+testTraceID, "application/protobuf")
	v2Resp := getTrace(oneSpanTrace(), "/api/v2/traces/"+testTraceID, "application/protobuf")
	for _, w := range []*httptest.ResponseRecorder{v1Resp, v2Resp} {
		if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/protobuf" {
			t.Fatalf("status = %d, Content-Type = %q", w.Code, w.Header().Get("Content-Type"))
		}
	}

	var v1Data v1.TracesData
	if err := proto.Unmarshal(v1Resp.Body.Bytes(), &v1Data); err != nil {
		t.Fatalf("v1 is not TracesData: %v", err)
	}

	// v2 is a TraceByIDResponse: the trace in field 1, empty metrics in field 2.
	want := protowire.AppendTag(nil, 1, protowire.BytesType)
	want = protowire.AppendBytes(want, v1Resp.Body.Bytes())
	want = append(want, 0x12, 0x00)
	if !bytes.Equal(v2Resp.Body.Bytes(), want) {
		t.Fatalf("v2 body = %x, want %x", v2Resp.Body.Bytes(), want)
	}
	if got := v1Data.ResourceSpans[0].ScopeSpans[0].Spans[0].Name; got != "GET /cart" {
		t.Fatalf("span name = %q", got)
	}
}

func TestTraceV1UnknownIDNotFound(t *testing.T) {
	for _, accept := range []string{"", "application/protobuf"} {
		w := getTrace(&fakeTempoTrace{}, "/api/traces/"+testTraceID, accept)
		if w.Code != http.StatusNotFound {
			t.Fatalf("Accept %q: status = %d, want 404", accept, w.Code)
		}
	}
}

// Tempo's v2 answers an unknown trace ID with 200 and an empty trace.
func TestTraceV2UnknownIDEmptyTrace(t *testing.T) {
	for accept, want := range map[string]struct {
		contentType string
		body        []byte
	}{
		"":                     {"application/json", []byte(`{"trace":{},"metrics":{}}`)},
		"application/protobuf": {"application/protobuf", []byte{0x0a, 0x00, 0x12, 0x00}},
	} {
		w := getTrace(&fakeTempoTrace{}, "/api/v2/traces/"+testTraceID, accept)
		if w.Code != http.StatusOK {
			t.Fatalf("Accept %q: status = %d, want 200", accept, w.Code)
		}
		if ct := w.Header().Get("Content-Type"); ct != want.contentType {
			t.Fatalf("Accept %q: Content-Type = %q, want %q", accept, ct, want.contentType)
		}
		if !bytes.Equal(w.Body.Bytes(), want.body) {
			t.Fatalf("Accept %q: body = %q, want %q", accept, w.Body.Bytes(), want.body)
		}
	}
}

func TestTraceV2TimeRange(t *testing.T) {
	svc := oneSpanTrace()
	w := getTrace(svc, "/api/v2/traces/"+testTraceID+"?start=10&end=20", "")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	if svc.startNS != 10e9 || svc.endNS != 20e9 {
		t.Fatalf("range = %d..%d, want 10e9..20e9 (start and end are Unix seconds)", svc.startNS, svc.endNS)
	}
}
