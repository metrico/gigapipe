package controller

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLokiJSONPushValuesReachTheMetricServices(t *testing.T) {
	reg := installMetricRouteRegistry(t)
	handler := PushStreamV2(NewMiddlewareConfig(WithOverallContextMiddleware))
	body := `{"streams":[{"stream":{"job":"a"},"values":[["1700000000000000000","ok"]]},
		{"stream":{"job":"b"},"entries":[{"ts":"1700000000000000000","value":1}]}]}`
	req := httptest.NewRequest("POST", "/loki/api/v1/push", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusNoContent {
		t.Fatalf("status: got %d, want 204: %s", w.Code, w.Body.String())
	}
	if got := stagingValues(t, reg.staging); len(got) != 1 || got[0] != 1 {
		t.Fatalf("staging values: got %v, want [1]", got)
	}
	if len(reg.series.reqs()) != 1 {
		t.Fatalf("series requests: got %d, want 1", len(reg.series.reqs()))
	}
	if len(reg.samples.reqs()) != 1 || len(reg.timeSeries.reqs()) != 1 {
		t.Fatal("the push's log line must reach the log insert services")
	}
}
