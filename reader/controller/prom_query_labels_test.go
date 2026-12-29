package controller

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-faster/jx"
	readermodel "github.com/metrico/qryn/v5/reader/model"
)

func TestLabelEndpointTimesParseAsTheSharedParser(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want *int64
	}{
		{"seconds", "1785416892", ms(1785416892000)},
		{"fractional seconds", "1785416892.5", ms(1785416892500)},
		{"milliseconds", "1785416892123", ms(1785416892123)},
		{"microseconds", "1785416892123456", ms(1785416892123)},
		{"nanoseconds", "1785416892123456789", ms(1785416892123)},
		{"rfc3339", "2026-07-30T13:00:00Z", ms(1785416400000)},
		{"rfc3339 fraction", "2026-07-30T13:00:00.25Z", ms(1785416400250)},
		{"prometheus min time", "-292273086-05-16T16:47:06Z", nil},
		{"prometheus max time", "292277025-08-18T07:12:54.999999999Z", nil},
		{"absent", "", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := optionalTimeMs(c.raw, "start")
			if err != nil {
				t.Fatal(err)
			}
			if (got == nil) != (c.want == nil) || got != nil && *got != *c.want {
				t.Fatalf("got %v, want %v", deref(got), deref(c.want))
			}
			if c.want == nil {
				return
			}
			shared, err := ParseTimeSecOrRFC(c.raw, time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			if shared.UnixMilli() != *got {
				t.Fatalf("got %d, ParseTimeSecOrRFC gives %d", *got, shared.UnixMilli())
			}
		})
	}
}

func TestLabelEndpointTimesRejectGarbage(t *testing.T) {
	for _, raw := range []string{"yesterday", "12:00", "1.2.3"} {
		if _, err := optionalTimeMs(raw, "end"); err == nil {
			t.Errorf("%q: expected an error", raw)
		}
	}
}

func ms(v int64) *int64 { return &v }

func deref(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func TestLabelEndpointsAnswerInPrometheusEnvelope(t *testing.T) {
	for name, tc := range map[string]struct {
		data      func(e *jx.Encoder)
		truncated bool
		want      string
	}{
		"label names": {jsonStrings([]string{"__name__", "job"}), false,
			`{"status":"success","data":["__name__","job"]}`},
		"series truncated": {jsonLabelSets([]map[string]string{{"job": "a\"b", "__name__": "up"}}), true,
			`{"status":"success","data":[{"__name__":"up","job":"a\"b"}],"warnings":["results truncated due to limit"]}`},
		"html characters": {jsonStrings([]string{"a<b&c>"}), false, `{"status":"success","data":["a<b&c>"]}`},
		"empty":           {jsonStrings(nil), false, `{"status":"success","data":[]}`},
		"metadata": {jsonMetadata(map[string][]readermodel.MetricMetadata{"up": {{Type: "gauge", Help: "h"}}}), false,
			`{"status":"success","data":{"up":[{"type":"gauge","help":"h","unit":""}]}}`},
		"exemplars": {jsonExemplars([]readermodel.ExemplarSeries{{
			SeriesLabels: map[string]string{"job": "a", "__name__": "up"},
			Exemplars: []readermodel.Exemplar{
				{Labels: map[string]string{"trace_id": "t"}, Value: 0.5, TimestampMs: 1700000000123},
				{Labels: map[string]string{}, Value: 1e-7, TimestampMs: 1700000000000},
			},
		}}), false,
			`{"status":"success","data":[{"seriesLabels":{"__name__":"up","job":"a"},"exemplars":[` +
				`{"labels":{"trace_id":"t"},"value":"0.5","timestamp":1700000000.123},` +
				`{"labels":{},"value":"1e-07","timestamp":1700000000}]}]}`},
	} {
		w := httptest.NewRecorder()
		promRespond(w, tc.data, tc.truncated)
		if w.Code != 200 || w.Header().Get("Content-Type") != "application/json" {
			t.Errorf("%s: status %d, content type %q", name, w.Code, w.Header().Get("Content-Type"))
		}
		if got := w.Body.String(); got != tc.want {
			t.Errorf("%s:\ngot  %s\nwant %s", name, got, tc.want)
		}
	}
}

func TestQueryExemplarsWithoutSelectorIsAnEmptyList(t *testing.T) {
	p := &PromQueryLabelsController{}
	w := httptest.NewRecorder()
	p.QueryExemplars(w, httptest.NewRequest("GET", "/api/v1/query_exemplars?query=vector(1)", nil))
	if got, want := w.Body.String(), `{"status":"success","data":[]}`; got != want {
		t.Fatalf("got %s (status %d), want %s", got, w.Code, want)
	}
}
