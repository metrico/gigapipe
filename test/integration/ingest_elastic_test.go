//go:build integration

// Ingestion conformance for the Elasticsearch document APIs (M8, #924): what
// Filebeat, Logstash, Vector or Fluent Bit send to /_bulk and /{index}/_doc,
// checked where gigapipe stores it in ClickHouse, the way the log cases in
// ingest_loki_push_test.go are.
//
// gigapipe stores each document as one log line holding the document's JSON
// as sent, labelled type="elastic", _index, and the action line's other string
// fields, at the time it receives it.
//
// The expected values are what gigapipe stores today, measured against a real
// stack. If a case fails after an intended change, review the difference and
// edit the case by hand.

package integration

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/test/integration/seed"
)

// elasticBulkResponse is the body gigapipe answers every accepted bulk or
// document request with.
const elasticBulkResponse = `{"errors":false,"took":0}`

// ndjson is the content type bulk clients send.
const ndjson = "application/x-ndjson"

func TestElasticConformance(t *testing.T) {
	run := fmt.Sprintf("elastic-%d", time.Now().UnixNano())
	// index is a per-case index name: Elasticsearch index names are lower case.
	index := func(name string) string { return strings.ToLower(run + "-" + name) }
	// action is a bulk action line for an index.
	action := func(op, idx string) string { return fmt.Sprintf(`{%q:{"_index":%q}}`, op, idx) }

	// The M2 seed's lines, one index per stream, each line a document.
	t.Run("seed", func(t *testing.T) {
		streams := seed.Default(run, time.Now().Add(-10*time.Minute).Truncate(time.Minute)).Logs()
		var body strings.Builder
		for _, s := range streams {
			for _, l := range s.Lines {
				body.WriteString(action("index", index(s.Labels["app"]+"-"+s.Labels["pod"])) + "\n" + l.Text + "\n")
			}
		}
		before := time.Now()
		elasticOK(t, http.MethodPost, "/_bulk", body.String())
		after := time.Now()

		for _, s := range streams {
			idx := index(s.Labels["app"] + "-" + s.Labels["pod"])
			rows := waitForElasticIndex(t, idx, len(s.Lines))
			want := map[string]string{"type": "elastic", "_index": idx, "service_name": "unknown"}
			if got := rows[0].labelMap(t); !maps.Equal(got, want) {
				t.Errorf("%s: labels %v, want %v", idx, got, want)
			}
			// The lines are stored as sent, at the time of receipt, a line never
			// before the one sent ahead of it. Two lines can get the same time
			// (the clock's resolution is a microsecond on some systems), and then
			// their order isn't defined, so lines are compared as a set.
			received := map[string]int64{}
			textBytes := 0
			for _, smp := range samplesWhere(t, "fingerprint = "+rows[0].Fingerprint) {
				received[smp.String] = smp.TimestampNs
				textBytes += len(smp.String)
				if smp.TimestampNs < before.Add(-time.Minute).UnixNano() || smp.TimestampNs > after.Add(time.Minute).UnixNano() {
					t.Errorf("%s: line %q at %d, want the time of receipt", idx, smp.String, smp.TimestampNs)
				}
				if smp.Type != sampleTypeLog || smp.Value != 0 {
					t.Errorf("%s: line %q type %d value %v, want type %d value 0", idx, smp.String, smp.Type, smp.Value, sampleTypeLog)
				}
			}
			if len(received) != len(s.Lines) {
				t.Errorf("%s: %d distinct lines stored, want %d", idx, len(received), len(s.Lines))
			}
			for i, l := range s.Lines {
				ts, ok := received[l.Text]
				if !ok {
					t.Errorf("%s: line %d not stored: %s", idx, i, l.Text)
					continue
				}
				if i > 0 && ts < received[s.Lines[i-1].Text] {
					t.Errorf("%s: line %d at %d, before line %d at %d", idx, i, ts, i-1, received[s.Lines[i-1].Text])
				}
			}

			var labelIndex []string
			for _, r := range query(t, fmt.Sprintf("SELECT DISTINCT key, val FROM %s WHERE fingerprint = %s ORDER BY key",
				table(labelIndexTable), rows[0].Fingerprint)) {
				labelIndex = append(labelIndex, fmt.Sprintf("%v=%v", r["key"], r["val"]))
			}
			if want := []string{"_index=" + idx, "service_name=unknown", "type=elastic"}; !slices.Equal(labelIndex, want) {
				t.Errorf("%s: %s rows %v, want %v", idx, labelIndexTable, labelIndex, want)
			}
			rollup := query(t, fmt.Sprintf("SELECT toString(countMerge(count)) AS lines, toString(sum(bytes)) AS bytes FROM %s WHERE fingerprint = %s",
				table(logsRollupTable), rows[0].Fingerprint))
			if got, want := fmt.Sprintf("%v lines, %v bytes", rollup[0]["lines"], rollup[0]["bytes"]), fmt.Sprintf("%d lines, %d bytes", len(s.Lines), textBytes); got != want {
				t.Errorf("%s: %s %s, want %s", idx, logsRollupTable, got, want)
			}
		}
	})

	t.Run("the action line's index wins over the path's", func(t *testing.T) {
		elasticOK(t, http.MethodPost, "/"+index("path")+"/_bulk",
			`{"index":{}}`+"\n"+`{"message":"path"}`+"\n"+
				action("create", index("action"))+"\n"+`{"message":"action"}`+"\n")

		for idx, line := range map[string]string{index("path"): `{"message":"path"}`, index("action"): `{"message":"action"}`} {
			rows := waitForElasticIndex(t, idx, 1)
			if got := samplesWhere(t, "fingerprint = "+rows[0].Fingerprint)[0].String; got != line {
				t.Errorf("%s: line %q, want %q", idx, got, line)
			}
		}
	})

	t.Run("the document's @timestamp is not used", func(t *testing.T) {
		before := time.Now()
		elasticOK(t, http.MethodPost, "/_bulk", action("index", index("timestamp"))+"\n"+`{"@timestamp":"2026-01-02T03:04:05.000Z","message":"old"}`+"\n")
		after := time.Now()

		rows := waitForElasticIndex(t, index("timestamp"), 1)
		if ts := samplesWhere(t, "fingerprint = "+rows[0].Fingerprint)[0].TimestampNs; ts < before.Add(-time.Minute).UnixNano() || ts > after.Add(time.Minute).UnixNano() {
			t.Errorf("timestamp %s, want the time of receipt", time.Unix(0, ts).UTC())
		}
	})

	t.Run("the action line's string fields are labels, so each _id is its own stream", func(t *testing.T) {
		idx := index("fields")
		elasticOK(t, http.MethodPost, "/_bulk",
			fmt.Sprintf(`{"index":{"_index":%q,"_id":"doc-1","routing":"r1","if_seq_no":5,"app":"checkout"}}`, idx)+"\n"+`{"message":"a"}`+"\n"+
				fmt.Sprintf(`{"index":{"_index":%q,"_id":"doc-2"}}`, idx)+"\n"+`{"message":"b"}`+"\n")

		// Numbers are dropped; app is a service_name candidate.
		want := map[string]map[string]string{
			`{"message":"a"}`: {"type": "elastic", "_index": idx, "_id": "doc-1", "routing": "r1", "app": "checkout", "service_name": "checkout"},
			`{"message":"b"}`: {"type": "elastic", "_index": idx, "_id": "doc-2", "service_name": "unknown"},
		}
		got := map[string]map[string]string{}
		for _, s := range waitForSeries(t, elasticIndexWhere(idx), 2) {
			got[samplesWhere(t, "fingerprint = "+s.Fingerprint)[0].String] = s.labelMap(t)
		}
		if !maps.EqualFunc(got, want, maps.Equal) {
			t.Errorf("labels by line\n got %v\nwant %v", got, want)
		}
	})

	t.Run("update and delete actions are skipped and reported as no errors", func(t *testing.T) {
		idx := index("update-delete")
		elasticOK(t, http.MethodPost, "/_bulk",
			fmt.Sprintf(`{"update":{"_index":%q,"_id":"u1"}}`, idx)+"\n"+`{"doc":{"message":"updated"}}`+"\n"+
				fmt.Sprintf(`{"delete":{"_index":%q,"_id":"d1"}}`, idx)+"\n"+
				action("index", idx)+"\n"+`{"message":"kept"}`+"\n")

		rows := waitForElasticIndex(t, idx, 1)
		if got := samplesWhere(t, "fingerprint = "+rows[0].Fingerprint); len(got) != 1 || got[0].String != `{"message":"kept"}` {
			t.Errorf("lines %v, want only the indexed document", got)
		}
	})

	t.Run("a document line without its own action line takes the previous one's", func(t *testing.T) {
		idx := index("orphan")
		elasticOK(t, http.MethodPost, "/_bulk", action("index", idx)+"\n"+`{"message":"first"}`+"\n"+`{"message":"second"}`+"\n")

		rows := waitForElasticIndex(t, idx, 2)
		var lines []string
		for _, s := range samplesWhere(t, "fingerprint = "+rows[0].Fingerprint) {
			lines = append(lines, s.String)
		}
		// Sent in one request, the two can share a timestamp, so they are
		// compared sorted.
		slices.Sort(lines)
		if want := slices.Sorted(slices.Values([]string{`{"message":"first"}`, `{"message":"second"}`})); !slices.Equal(lines, want) {
			t.Errorf("lines %q, want %q", lines, want)
		}
	})

	t.Run("single documents", func(t *testing.T) {
		cases := map[string]struct {
			method, path, body string
			labels             map[string]string
		}{
			"doc":         {http.MethodPost, "/" + index("doc") + "/_doc", `{"message":"doc"}`, map[string]string{"_index": index("doc")}},
			"doc-id":      {http.MethodPut, "/" + index("doc-id") + "/_doc/id-7", `{"message":"doc"}`, map[string]string{"_index": index("doc-id"), "_id": "id-7"}},
			"create-id":   {http.MethodPut, "/" + index("create-id") + "/_create/id-8", `{"message":"doc"}`, map[string]string{"_index": index("create-id"), "_id": "id-8"}},
			"not-json":    {http.MethodPost, "/" + index("not-json") + "/_doc", `not json`, map[string]string{"_index": index("not-json")}},
			"post-create": {http.MethodPost, "/" + index("post-create") + "/_create/id-9", `{"message":"doc"}`, map[string]string{"_index": index("post-create"), "_id": "id-9"}},
		}
		for name, c := range cases {
			status, body, product := elasticRequest(t, c.method, c.path, c.body)
			// Unlike the bulk API, the document API doesn't send X-Elastic-Product.
			if status != http.StatusOK || body != elasticBulkResponse || product != "" {
				t.Errorf("%s: status %d, body %q, X-Elastic-Product %q; want 200, %s and none", name, status, body, product, elasticBulkResponse)
			}
		}
		for name, c := range cases {
			rows := waitForElasticIndex(t, c.labels["_index"], 1)
			want := maps.Clone(c.labels)
			want["type"], want["service_name"] = "elastic", "unknown"
			if got := rows[0].labelMap(t); !maps.Equal(got, want) {
				t.Errorf("%s: labels %v, want %v", name, got, want)
			}
			// The document is stored as sent, even when it isn't JSON.
			if got := samplesWhere(t, "fingerprint = "+rows[0].Fingerprint)[0].String; got != c.body {
				t.Errorf("%s: line %q, want %q", name, got, c.body)
			}
		}
	})

	t.Run("a bulk request with no index or with a line that isn't JSON is rejected whole", func(t *testing.T) {
		for name, c := range map[string]struct {
			body, idx, message string
		}{
			"no index": {`{"index":{}}` + "\n" + `{"message":"x"}` + "\n", "", `{"message":"index is missing","success":false}`},
			"not JSON": {action("index", index("invalid")) + "\n" + `{"message":"before"}` + "\n" + `not json` + "\n" +
				action("index", index("invalid")) + "\n" + `{"message":"after"}` + "\n", index("invalid"),
				`{"message":"\"{\" expected: unexpected byte 110 'n' at 0","success":false}`},
		} {
			status, body, _ := elasticRequest(t, http.MethodPost, "/_bulk", c.body)
			if status != http.StatusBadRequest || strings.TrimSpace(body) != c.message {
				t.Errorf("%s: status %d, body %q; want 400, %s", name, status, body, c.message)
			}
			if c.idx != "" {
				// The valid document before the bad line isn't stored either. A
				// later request is stored by now, so it would be.
				sentinel := index("after-invalid")
				elasticOK(t, http.MethodPost, "/_bulk", action("index", sentinel)+"\n"+`{"message":"later"}`+"\n")
				waitForElasticIndex(t, sentinel, 1)
				if got := seriesWhere(t, elasticIndexWhere(c.idx)); len(got) != 0 {
					t.Errorf("%s: %d series stored, want none", name, len(got))
				}
			}
		}
	})

	t.Run("a line over 64 KiB silently ends the request, keeping what came before it", func(t *testing.T) {
		idx := index("big-line")
		big := `{"message":"` + strings.Repeat("a", 70000) + `"}`
		under := `{"message":"` + strings.Repeat("a", 65000) + `"}`
		elasticOK(t, http.MethodPost, "/_bulk",
			action("index", idx)+"\n"+`{"message":"before"}`+"\n"+
				action("index", idx)+"\n"+under+"\n"+
				action("index", idx)+"\n"+big+"\n"+
				action("index", idx)+"\n"+`{"message":"after"}`+"\n")

		// A later request is stored by now, so the lost lines would be too.
		elasticOK(t, http.MethodPost, "/_bulk", action("index", index("after-big-line"))+"\n"+`{"message":"later"}`+"\n")
		waitForElasticIndex(t, index("after-big-line"), 1)
		rows := waitForElasticIndex(t, idx, 2)
		var lines []string
		for _, s := range samplesWhere(t, "fingerprint = "+rows[0].Fingerprint) {
			lines = append(lines, s.String)
		}
		slices.Sort(lines)
		if want := slices.Sorted(slices.Values([]string{`{"message":"before"}`, under})); !slices.Equal(lines, want) {
			t.Errorf("stored %d lines, want the 2 before the long line (the second %d bytes)", len(lines), len(under))
		}
	})
}

// elasticRequest sends body and returns the status, body and
// X-Elastic-Product header.
func elasticRequest(t *testing.T, method, path, body string) (int, string, string) {
	t.Helper()
	req, err := http.NewRequest(method, baseURL()+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", ndjson)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw), resp.Header.Get("X-Elastic-Product")
}

// elasticOK sends a bulk request and checks gigapipe's answer to it.
func elasticOK(t *testing.T, method, path, body string) {
	t.Helper()
	status, got, product := elasticRequest(t, method, path, body)
	if status != http.StatusOK || got != elasticBulkResponse || product != "Elasticsearch" {
		t.Fatalf("%s %s: status %d, body %q, X-Elastic-Product %q; want 200, %s, Elasticsearch", method, path, status, got, product, elasticBulkResponse)
	}
}

func elasticIndexWhere(idx string) string {
	return fmt.Sprintf("JSONExtractString(labels, '_index') = %s", sqlString(idx))
}

// waitForElasticIndex waits until an index's documents are stored, lines of
// them in one stream, and returns its series rows.
func waitForElasticIndex(t *testing.T, idx string, lines int) []seriesRow {
	t.Helper()
	waitForSamples(t, fmt.Sprintf("fingerprint IN (SELECT fingerprint FROM %s WHERE %s)", table(seriesTable), elasticIndexWhere(idx)), lines)
	return waitForSeries(t, elasticIndexWhere(idx), 1)
}
