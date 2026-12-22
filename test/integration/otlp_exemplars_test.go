//go:build integration

// Every exemplar of an OTLP data point reaches /api/v1/query_exemplars with its
// own value, its span id and its filtered attributes, also when several fall
// in the same histogram bucket (#1037).

package integration

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestOTLPHistogramKeepsEveryExemplarOfABucket(t *testing.T) {
	waitReady(t)
	name := fmt.Sprintf("it_otlp_ex_%d", time.Now().UnixNano())
	tsNs := time.Now().Add(-time.Minute).Truncate(time.Millisecond).UnixNano()
	exemplarJSON := func(value float64, traceID, spanID, customer string) string {
		return fmt.Sprintf(`{"timeUnixNano":"%d","asDouble":%v,"traceId":"%s","spanId":"%s",
			"filteredAttributes":[{"key":"customer.id","value":{"stringValue":"%s"}}]}`,
			tsNs, value, traceID, spanID, customer)
	}
	// Both exemplars fall in the le="1" bucket.
	body := fmt.Sprintf(`{"resourceMetrics":[{"resource":{"attributes":[
		{"key":"service.name","value":{"stringValue":"it"}}]},
		"scopeMetrics":[{"metrics":[{"name":"%s","histogram":{"aggregationTemporality":2,"dataPoints":[{
			"timeUnixNano":"%d","count":"3","sum":1.5,"explicitBounds":[0.1,1],"bucketCounts":["1","2","0"],
			"exemplars":[%s,%s]}]}}]}]}]}`, name, tsNs,
		exemplarJSON(0.3, "MDEyMzQ1Njc4OWFiY2RlZg==", "MDEyMzQ1Njc=", "c1"),
		exemplarJSON(0.7, "ZmVkY2JhOTg3NjU0MzIxMA==", "NzY1NDMyMTA=", "c2"))
	if code, resp := post(t, "/v1/metrics", "application/json", body); code != http.StatusOK {
		t.Fatalf("OTLP status = %d: %s", code, resp)
	}

	type exemplar struct {
		Labels    map[string]string `json:"labels"`
		Value     string            `json:"value"`
		Timestamp float64           `json:"timestamp"`
	}
	type exemplarSeries struct {
		SeriesLabels map[string]string `json:"seriesLabels"`
		Exemplars    []exemplar        `json:"exemplars"`
	}
	ts := float64(tsNs/int64(time.Millisecond)) / 1000
	want := []exemplar{
		{Labels: map[string]string{"customer_id": "c1", "span_id": "3031323334353637",
			"trace_id": "30313233343536373839616263646566"}, Value: "0.3", Timestamp: ts},
		{Labels: map[string]string{"customer_id": "c2", "span_id": "3736353433323130",
			"trace_id": "66656463626139383736353433323130"}, Value: "0.7", Timestamp: ts},
	}
	query := url.Values{"query": {name + "_bucket"}}
	var got []exemplarSeries
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(time.Second) {
		res, _ := labelGet(t, "/api/v1/query_exemplars", query)
		if got = decode[[]exemplarSeries](t, res.Data); len(got) == 1 && len(got[0].Exemplars) == len(want) {
			break
		}
	}
	if len(got) != 1 || got[0].SeriesLabels["le"] != "1" {
		t.Fatalf("exemplar series = %+v, want one, on le=\"1\"", got)
	}
	slices.SortFunc(got[0].Exemplars, func(a, b exemplar) int { return strings.Compare(a.Value, b.Value) })
	if !reflect.DeepEqual(got[0].Exemplars, want) {
		t.Fatalf("exemplars = %+v, want %+v", got[0].Exemplars, want)
	}
}
