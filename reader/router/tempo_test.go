package router

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRouteTempoTraceByID(t *testing.T) {
	mux := http.NewServeMux()
	RouteTempo(mux, nil)
	for path, want := range map[string]string{
		"/api/traces/abc":          "GET /api/traces/{traceId}",
		"/tempo/api/traces/abc":    "GET /tempo/api/traces/{traceId}",
		"/api/traces/abc/json":     "GET /api/traces/{traceId}/json",
		"/api/v2/traces/abc":       "GET /api/v2/traces/{traceId}",
		"/tempo/api/v2/traces/abc": "GET /tempo/api/v2/traces/{traceId}",
	} {
		_, pattern := mux.Handler(httptest.NewRequest(http.MethodGet, path, nil))
		if pattern != want {
			t.Errorf("%s routes to %q, want %q", path, pattern, want)
		}
	}
}
