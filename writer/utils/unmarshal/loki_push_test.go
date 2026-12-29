package unmarshal

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/metrico/qryn/v5/writer/model"
	"github.com/metrico/qryn/v5/writer/utils/metriccache"
	"github.com/metrico/qryn/v5/writer/utils/proto/logproto"
	"google.golang.org/protobuf/proto"
)

type lokiPushResult struct {
	err     error
	rows    int
	types   []uint8
	message []string
	metrics metricRows
}

func pushLoki(t *testing.T, parse ParsingFunction, body []byte) lokiPushResult {
	t.Helper()
	withCityHashFingerprints(t)
	var res lokiPushResult
	ctx := metriccache.NewContext(context.Background(), newNode(t))
	for resp := range parse(ctx, bytes.NewReader(body), newTestFPCache(t)) {
		if resp.Error != nil {
			res.err = resp.Error
			continue
		}
		ch := make(chan *model.ParserResponse, 1)
		ch <- &model.ParserResponse{MetricSamplesRequest: resp.MetricSamplesRequest,
			MetricSeriesRequest: resp.MetricSeriesRequest}
		close(ch)
		m := collectMetricRows(t, ch)
		res.metrics.staging = append(res.metrics.staging, m.staging...)
		res.metrics.series = append(res.metrics.series, m.series...)
		if d, ok := resp.SamplesRequest.(*model.TimeSamplesData); ok {
			res.rows += len(d.MType)
			res.types = append(res.types, d.MType...)
			res.message = append(res.message, d.MMessage...)
		}
	}
	return res
}

func TestLokiJSONPushLineIsTypedLog(t *testing.T) {
	res := pushLoki(t, DecodePushRequestStringV2, []byte(`{"streams":[
		{"stream":{"job":"a"},"values":[["1700000000000000000","one"],["1700000000000000001","two",{"trace_id":"x"}]]},
		{"labels":"{job=\"b\"}","entries":[{"ts":"1700000000000000000","line":"three"}]}]}`))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if strings.Join(res.message, ",") != "one,two,three" {
		t.Fatalf("lines: got %q", res.message)
	}
	for _, tp := range res.types {
		if tp != model.SAMPLE_TYPE_LOG {
			t.Fatalf("types: got %v, want every row typed %d", res.types, model.SAMPLE_TYPE_LOG)
		}
	}
}

// An entry's value lands in the metric rows under the stream's labels, and
// the request's lines stay log rows.
func TestLokiJSONPushValuesAreMetricSamples(t *testing.T) {
	res := pushLoki(t, DecodePushRequestStringV2, []byte(`{"streams":[
		{"stream":{"job":"first"},"values":[["1000000000","kept"]]},
		{"labels":"{job=\"a\"}","entries":[{"ts":"2000000000","line":"ok"},{"ts":"3000000000","value":1.5}]},
		{"entries":[{"ts":"4000000000","line":"x","value":2}],"stream":{"job":"b"}},
		{"stream":{"job":"c"},"values":[["5000000000","y",3]]}]}`))
	if res.err != nil {
		t.Fatal(res.err)
	}
	if strings.Join(res.message, ",") != "kept,ok,x,y" {
		t.Fatalf("lines: got %q", res.message)
	}
	for _, tp := range res.types {
		if tp != model.SAMPLE_TYPE_LOG {
			t.Fatalf("types: got %v, want every row typed %d", res.types, model.SAMPLE_TYPE_LOG)
		}
	}
	var got []string
	for _, r := range res.metrics.staging {
		got = append(got, fmt.Sprintf("%d=%g", r.tsMs, r.value))
	}
	if strings.Join(got, ",") != "3000=1.5,4000=2,5000=3" {
		t.Fatalf("metric samples: got %v", got)
	}
	var jobs []string
	for _, r := range res.metrics.series {
		jobs = append(jobs, r.labels["job"])
	}
	if strings.Join(jobs, ",") != "a,b,c" {
		t.Fatalf("metric series jobs: got %v", jobs)
	}
}

func TestLokiProtobufPushIsTypedLog(t *testing.T) {
	body, err := proto.Marshal(&logproto.PushRequest{Streams: []*logproto.StreamAdapter{{
		Labels: `{job="a"}`,
		Entries: []*logproto.EntryAdapter{
			{Timestamp: &logproto.Timestamp{Seconds: 1700000000}, Line: []byte("one")},
			{Timestamp: &logproto.Timestamp{Seconds: 1700000001}, Line: []byte("two")},
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	res := pushLoki(t, UnmarshalProtoV2, body)
	if res.err != nil {
		t.Fatal(res.err)
	}
	if strings.Join(res.message, ",") != "one,two" || res.types[0] != model.SAMPLE_TYPE_LOG || res.types[1] != model.SAMPLE_TYPE_LOG {
		t.Fatalf("rows: got %q typed %v", res.message, res.types)
	}
}

func TestLokiJSONPushWithoutValuesNeedsNoMetricCaches(t *testing.T) {
	withCityHashFingerprints(t)
	body := `{"streams":[{"stream":{"job":"a"},"values":[["1000000000","x"]],` +
		`"entries":[{"ts":"2000000000","line":"y"}]}]}`
	rows := 0
	for resp := range DecodePushRequestStringV2(context.Background(), strings.NewReader(body), newTestFPCache(t)) {
		if resp.Error != nil {
			t.Fatal(resp.Error)
		}
		if d, ok := resp.SamplesRequest.(*model.TimeSamplesData); ok {
			rows += len(d.MType)
		}
	}
	if rows != 2 {
		t.Fatalf("log rows: got %d, want 2", rows)
	}
}

func TestLokiJSONPushValueWithoutLine(t *testing.T) {
	for name, stream := range map[string]string{
		"values":  `"values":[["1000000000","",3]]`,
		"entries": `"entries":[{"ts":"1000000000","value":3}]`,
	} {
		t.Run(name, func(t *testing.T) {
			res := pushLoki(t, DecodePushRequestStringV2, []byte(`{"streams":[{"stream":{"job":"a"},`+stream+`}]}`))
			if res.err != nil {
				t.Fatal(res.err)
			}
			wantRows := map[string]int{"values": 1, "entries": 0}[name]
			if res.rows != wantRows {
				t.Fatalf("log rows: got %d (%q), want %d", res.rows, res.message, wantRows)
			}
			if len(res.metrics.staging) != 1 || res.metrics.staging[0].value != 3 {
				t.Fatalf("metric samples: got %+v", res.metrics.staging)
			}
		})
	}
}
