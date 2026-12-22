//go:build integration

package integration

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/metrico/qryn/v5/writer/utils/proto/prompb"
	"google.golang.org/protobuf/proto"
)

// gaugeSamples is a gauge every 20s with negative values, rises and falls, ending at 06:40.
// It is NaN at 00:20 and 03:00, +Inf at 04:00 and -Inf at 05:20.
func gaugeSamples(t0 int64) []*prompb.Sample {
	var res []*prompb.Sample
	for n := int64(1); n <= 20; n++ {
		v := float64(n*7%23) - 9.5
		switch n {
		case 1, 9:
			v = math.NaN()
		case 12:
			v = math.Inf(1)
		case 16:
			v = math.Inf(-1)
		}
		res = append(res, &prompb.Sample{Timestamp: t0 + n*20000, Value: v})
	}
	return res
}

// writeProbe remote-writes the probe counter {job="probe"} and a gauge {job="probe",
// instance="b"} under a fresh name, and waits until both are readable. Its t0 lies off the
// 5m grid, so no query on a one-minute grid is an aligned read.
func writeProbe(t *testing.T) (string, int64) {
	t.Helper()
	return writeProbeAt(t, offFiveMinuteGrid())
}

// offFiveMinuteGrid is a t0 about two hours back, one minute off the 5m grid.
func offFiveMinuteGrid() int64 {
	return time.Now().Add(-2 * time.Hour).Truncate(5 * time.Minute).Add(time.Minute).UnixMilli()
}

func writeProbeAt(t *testing.T, t0 int64) (string, int64) {
	t.Helper()
	waitReady(t)
	name := fmt.Sprintf("it_pushdown_%d", time.Now().UnixNano())
	remoteWrite(t,
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "job", Value: "probe"}},
			Samples: probeSamples(t0)},
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "instance", Value: "b"}, {Name: "job", Value: "probe"}},
			Samples: gaugeSamples(t0)})
	eventually(t, fmt.Sprintf("SELECT count() FROM metric_samples WHERE fingerprint IN "+
		"(SELECT fingerprint FROM metric_series WHERE name = '%s')", name), "54")
	return name, t0
}

func remoteWrite(t *testing.T, series ...*prompb.TimeSeries) {
	t.Helper()
	remoteWriteRequest(t, &prompb.WriteRequest{Timeseries: series})
}

func remoteWriteRequest(t *testing.T, req *prompb.WriteRequest) {
	t.Helper()
	body, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(baseURL()+"/api/v1/prom/remote/write", "application/x-protobuf",
		bytes.NewReader(snappy.Encode(nil, body)))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("remote write status = %d", resp.StatusCode)
	}
}

// promFailure returns the body of a query that fails, failing the test if it succeeds.
func promFailure(t *testing.T, path string, params url.Values) string {
	t.Helper()
	resp, err := http.Get(baseURL() + path + "?" + params.Encode())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusOK {
		t.Errorf("%s %v succeeded: %s", path, params, body)
	}
	return string(body)
}

// series is a query result keyed by label set: timestamp (ms) to value.
type series map[string]map[int64]float64

func resultSeries(t *testing.T, res promResponse, shiftMs int64) series {
	t.Helper()
	out := series{}
	for _, r := range res.Data.Result {
		keys := make([]string, 0, len(r.Metric))
		for k, v := range r.Metric {
			keys = append(keys, k+"="+v)
		}
		sort.Strings(keys)
		pts := map[int64]float64{}
		points := r.Values
		if len(points) == 0 {
			points = [][2]any{r.Value}
		}
		for _, p := range points {
			f, err := strconv.ParseFloat(p[1].(string), 64)
			if err != nil {
				t.Fatal(err)
			}
			pts[int64(math.Round(p[0].(float64)*1000))-shiftMs] = f
		}
		out[strings.Join(keys, ",")] = pts
	}
	return out
}

func rangeQuery(t *testing.T, query string, start, end, shiftMs int64) series {
	t.Helper()
	return rangeFrom(t, baseURL(), query, start, end, 60000, shiftMs)
}

// rangeFrom runs a range query at the gigapipe at base, its grid shifted by shiftMs and its
// result shifted back.
func rangeFrom(t *testing.T, base, query string, start, end, stepMs, shiftMs int64) series {
	t.Helper()
	return resultSeries(t, promGetFrom(t, base, "/api/v1/query_range", url.Values{"query": {query},
		"start": {fmt.Sprint((start + shiftMs) / 1000)}, "end": {fmt.Sprint((end + shiftMs) / 1000)},
		"step": {fmt.Sprint(stepMs / 1000)}}), shiftMs)
}

func instantQuery(t *testing.T, query string, at, shiftMs int64) series {
	t.Helper()
	return instantFrom(t, baseURL(), query, at, shiftMs)
}

func instantFrom(t *testing.T, base, query string, at, shiftMs int64) series {
	t.Helper()
	return resultSeries(t, promGetFrom(t, base, "/api/v1/query", url.Values{"query": {query},
		"time": {fmt.Sprint((at + shiftMs) / 1000)}}), shiftMs)
}

// sameSeries reports where got and want differ: label sets, timestamps, or values beyond
// float64 rounding.
func sameSeries(got, want series) string {
	if len(got) != len(want) {
		return fmt.Sprintf("%d series, want %d", len(got), len(want))
	}
	for lbls, wp := range want {
		gp, ok := got[lbls]
		if !ok {
			return "no series " + lbls
		}
		if len(gp) != len(wp) {
			return fmt.Sprintf("%s: %d points %v, want %d %v", lbls, len(gp), gp, len(wp), wp)
		}
		for ts, w := range wp {
			g, ok := gp[ts]
			if !ok || math.IsNaN(g) != math.IsNaN(w) || math.IsInf(w, 0) && g != w ||
				!math.IsInf(w, 0) && math.Abs(g-w) > 1e-9*math.Max(1, math.Abs(w)) {
				return fmt.Sprintf("%s at %d: %v, want %v", lbls, ts, g, w)
			}
		}
	}
	return ""
}
