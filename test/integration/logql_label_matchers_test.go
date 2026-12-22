//go:build integration

// Regression test for issue #1109: LogQL stream selectors follow Prometheus
// label matching. A stream without a label reads as having it with the empty
// value, so a matcher that accepts "" keeps it, and regex matchers must match
// the whole value.

package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// streamInstances runs a LogQL instant query and returns the sorted values of
// the inst label of the streams it returns.
func streamInstances(t *testing.T, query string) []string {
	t.Helper()
	u := baseURL() + "/loki/api/v1/query?query=" + url.QueryEscape(query)
	var out struct {
		Data struct {
			Result []struct {
				Stream map[string]string `json:"stream"`
			} `json:"result"`
		} `json:"data"`
	}
	getJSON(t, u, &out)
	insts := []string{}
	for _, s := range out.Data.Result {
		insts = append(insts, s.Stream["inst"])
	}
	slices.Sort(insts)
	return slices.Compact(insts)
}

// seriesInstances asks /loki/api/v1/series for match and returns the sorted
// values of the inst label of the series it returns.
func seriesInstances(t *testing.T, match string, start, end time.Time) []string {
	t.Helper()
	q := url.Values{}
	q.Set("match[]", match)
	q.Set("start", strconv.FormatInt(start.UnixNano(), 10))
	q.Set("end", strconv.FormatInt(end.UnixNano(), 10))
	var out struct {
		Data []map[string]string `json:"data"`
	}
	getJSON(t, baseURL()+"/loki/api/v1/series?"+q.Encode(), &out)
	insts := []string{}
	for _, s := range out.Data {
		insts = append(insts, s["inst"])
	}
	slices.Sort(insts)
	return insts
}

func getJSON(t *testing.T, u string, out any) {
	t.Helper()
	resp, err := http.Get(u)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: status = %d, body = %q", u, resp.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		t.Fatalf("decode %s: %v\nbody: %s", u, err, raw)
	}
}

func TestLogQLLabelMatchersFollowPrometheusSemantics(t *testing.T) {
	waitReady(t)

	// Unique job per run so repeated runs against a shared ClickHouse don't
	// read each other's data.
	job := "itest_matchers_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	now := time.Now()
	ts := strconv.FormatInt(now.UnixNano(), 10)
	stream := func(inst, env string) lokiPushStream {
		labels := map[string]string{"job": job, "inst": inst}
		if env != "" {
			labels["env"] = env
		}
		return lokiPushStream{Stream: labels, Values: [][]string{{ts, "line " + inst}}}
	}
	pushStreams(t, []lokiPushStream{
		stream("a", "prod"),
		stream("b", "dev"),
		stream("c", ""), // no env label
		stream("d", "production"),
	})

	sel := func(m string) string { return fmt.Sprintf(`{job=%q, %s}`, job, m) }
	deadline := time.Now().Add(30 * time.Second)
	for len(streamInstances(t, fmt.Sprintf(`{job=%q}`, job))) < 4 {
		if time.Now().After(deadline) {
			t.Fatal("pushed streams never became queryable")
		}
		time.Sleep(time.Second)
	}

	tests := []struct {
		matcher string
		want    []string
	}{
		{`env!="prod"`, []string{"b", "c", "d"}},
		{`env!~"prod"`, []string{"b", "c", "d"}},
		{`env!~"prod.*"`, []string{"b", "c"}},
		{`env=~"|prod"`, []string{"a", "c"}},
		{`env=~"(dev)?"`, []string{"b", "c"}},
		{`env=~"prod"`, []string{"a"}},
		{`env=~"pro"`, []string{}},
		{`env=~"prod|production"`, []string{"a", "d"}},
		{`env!~""`, []string{"a", "b", "d"}},
		{`env=""`, []string{"c"}},
		{`env!=""`, []string{"a", "b", "d"}},
		{`env=~".*"`, []string{"a", "b", "c", "d"}},
		{`env=~".+"`, []string{"a", "b", "d"}},
	}
	for _, tt := range tests {
		t.Run("query "+tt.matcher, func(t *testing.T) {
			if got := streamInstances(t, sel(tt.matcher)); !slices.Equal(got, tt.want) {
				t.Errorf("%s returned streams %v, want %v", sel(tt.matcher), got, tt.want)
			}
		})
		t.Run("series "+tt.matcher, func(t *testing.T) {
			got := seriesInstances(t, sel(tt.matcher), now.Add(-time.Hour), now.Add(time.Minute))
			if !slices.Equal(got, tt.want) {
				t.Errorf("series %s returned %v, want %v", sel(tt.matcher), got, tt.want)
			}
		})
	}
}

// A label regex lets . match a newline in the value, as Prometheus does.
func TestLogQLLabelRegexDotMatchesNewline(t *testing.T) {
	waitReady(t)

	job := "itest_newline_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	ts := strconv.FormatInt(time.Now().UnixNano(), 10)
	pushStreams(t, []lokiPushStream{
		{Stream: map[string]string{"job": job, "inst": "n1", "note": "a\nb"}, Values: [][]string{{ts, "n1"}}},
		{Stream: map[string]string{"job": job, "inst": "n2", "note": "ab"}, Values: [][]string{{ts, "n2"}}},
	})
	deadline := time.Now().Add(30 * time.Second)
	for len(streamInstances(t, fmt.Sprintf(`{job=%q}`, job))) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("pushed streams never became queryable")
		}
		time.Sleep(time.Second)
	}

	for _, tt := range []struct {
		matcher string
		want    []string
	}{
		{`note=~"a.b"`, []string{"n1"}},
		{`note!~"a.b"`, []string{"n2"}},
		{`note=~"a.*b"`, []string{"n1", "n2"}},
	} {
		sel := fmt.Sprintf(`{job=%q, %s}`, job, tt.matcher)
		if got := streamInstances(t, sel); !slices.Equal(got, tt.want) {
			t.Errorf("%s returned streams %v, want %v", sel, got, tt.want)
		}
	}
}

// A selector with more than eight matchers, one of them an exclusion past the
// eighth position, still finds its streams.
func TestLogQLSelectorWithManyMatchers(t *testing.T) {
	waitReady(t)

	job := "itest_many_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	ts := strconv.FormatInt(time.Now().UnixNano(), 10)
	labels := func(inst, env string) map[string]string {
		l := map[string]string{"job": job, "inst": inst}
		for i := 0; i < 9; i++ {
			l[fmt.Sprintf("l%d", i)] = "v"
		}
		if env != "" {
			l["env"] = env
		}
		return l
	}
	pushStreams(t, []lokiPushStream{
		{Stream: labels("m1", ""), Values: [][]string{{ts, "m1"}}},
		{Stream: labels("m2", "prod"), Values: [][]string{{ts, "m2"}}},
		{Stream: labels("m3", "dev"), Values: [][]string{{ts, "m3"}}},
	})
	deadline := time.Now().Add(30 * time.Second)
	for len(streamInstances(t, fmt.Sprintf(`{job=%q}`, job))) < 3 {
		if time.Now().After(deadline) {
			t.Fatal("pushed streams never became queryable")
		}
		time.Sleep(time.Second)
	}

	matchers := []string{fmt.Sprintf(`job=%q`, job)}
	for i := 0; i < 9; i++ {
		matchers = append(matchers, fmt.Sprintf(`l%d="v"`, i))
	}
	all := "{" + strings.Join(matchers, ", ") + "}"
	withExclusion := "{" + strings.Join(append(matchers, `env!="prod"`), ", ") + "}"
	if got, want := streamInstances(t, all), []string{"m1", "m2", "m3"}; !slices.Equal(got, want) {
		t.Errorf("%s returned streams %v, want %v", all, got, want)
	}
	if got, want := streamInstances(t, withExclusion), []string{"m1", "m3"}; !slices.Equal(got, want) {
		t.Errorf("%s returned streams %v, want %v", withExclusion, got, want)
	}
}
