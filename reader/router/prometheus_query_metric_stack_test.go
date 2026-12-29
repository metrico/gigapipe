package router

import (
	"database/sql/driver"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	clconfig "github.com/metrico/cloki-config"
	"github.com/metrico/qryn/v5/reader/config"
	"github.com/metrico/qryn/v5/reader/utils/fakeclickhouse"
)

// serveOneSeries routes the Prometheus query endpoints, reading raw samples, over a fake
// ClickHouse holding the series x{job="probe"} with value 7 at 00:01 and 8 at 00:02.
func serveOneSeries(t *testing.T) (*http.ServeMux, *fakeclickhouse.DB) {
	t.Helper()
	if config.Cloki == nil {
		config.Cloki = clconfig.New(clconfig.CLOKI_READER, nil, "", "")
	}
	db := fakeclickhouse.New(func(query string) (fakeclickhouse.Result, error) {
		if !strings.HasPrefix(query, "SELECT fingerprint, any(labels)") {
			return fakeclickhouse.Result{Columns: []string{"fingerprint", "timestamp", "value"}, Rows: [][]driver.Value{
				{uint64(1), time.UnixMilli(60000), 7.0},
				{uint64(1), time.UnixMilli(120000), 8.0},
			}}, nil
		}
		return fakeclickhouse.Result{Columns: []string{"fingerprint", "label_set"}, Rows: [][]driver.Value{
			{uint64(1), map[string]string{"__name__": "x", "job": "probe"}},
		}}, nil
	})
	app := http.NewServeMux()
	RoutePrometheusQueryRange(app, db, false)
	return app, db
}

type promResult struct {
	Data struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Value  [2]any            `json:"value"`
			Values [][2]any          `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

func get(t *testing.T, app *http.ServeMux, target string) promResult {
	t.Helper()
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest("GET", target, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body)
	}
	var res promResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	return res
}

// isLabelsQuery reports whether query reads a pushdown's label rows.
func isLabelsQuery(query string) bool {
	return strings.Contains(query, " AS labels FROM (")
}

// onlyQuery returns the one query db received besides a pushdown's labels query, failing
// unless there is exactly one.
func onlyQuery(t *testing.T, db *fakeclickhouse.DB) string {
	t.Helper()
	var q []string
	for _, query := range db.Queries() {
		if !isLabelsQuery(query) {
			q = append(q, query)
		}
	}
	if len(q) != 1 {
		t.Fatalf("queries = %q, want one pushdown", q)
	}
	return q[0]
}

func TestInstantQueryWithNegativeOffset(t *testing.T) {
	app, _ := serveOneSeries(t)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest("GET",
		"/api/v1/query?time=60&query="+url.QueryEscape("x offset -1m"), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body)
	}
	var res struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if len(res.Data.Result) != 1 || res.Data.Result[0].Value[1] != "8" || res.Data.Result[0].Metric["job"] != "probe" {
		t.Fatalf("result = %s", rec.Body)
	}
}

func TestRangeQueryEvaluatesAtTheRequestedTimestamps(t *testing.T) {
	app, db := serveOneSeries(t)
	res := get(t, app, "/api/v1/query_range?start=61&end=121&step=60&query=x")
	if len(res.Data.Result) != 1 {
		t.Fatalf("result = %+v", res)
	}
	want := [][2]any{{61.0, "7"}, {121.0, "8"}}
	got := res.Data.Result[0].Values
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("values = %v, want %v", got, want)
	}
	if q := db.Queries(); len(q) != 2 || !strings.Contains(q[1], "timestamp <= fromUnixTimestamp64Milli(121000)") {
		t.Errorf("raw read %q does not end at the last requested timestamp", q)
	}
}

func TestRangeQueryRejectsAStepWithTooManyPoints(t *testing.T) {
	for _, target := range []string{
		"/api/v1/query_range?start=0&end=600&step=0&query=" + url.QueryEscape("rate(x[5m])"),
		"/api/v1/query_range?start=0&end=600&step=0.001&query=" + url.QueryEscape("rate(x[5m])"),
	} {
		app, db := serveOneSeries(t)
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, httptest.NewRequest("GET", target, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400, body = %s", target, rec.Code, rec.Body)
		}
		if q := db.Queries(); len(q) != 0 {
			t.Errorf("%s: queries reached ClickHouse: %q", target, q)
		}
	}
}
