package service

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jmoiron/sqlx"
	"github.com/metrico/cloki-config/config"
	"github.com/metrico/qryn/v5/ctrl/logger"
	"github.com/metrico/qryn/v5/ctrl/qryn/maintenance"
	"github.com/metrico/qryn/v5/reader/model"
	"github.com/metrico/qryn/v5/reader/utils/dsn"
	"github.com/metrico/qryn/v5/shared/chtest"
	"github.com/metrico/qryn/v5/shared/distconfig"
)

// everySpanStore is a migrated database, single node or Distributed tables over
// the shards of a cluster, served by a TempoService.
type everySpanStore struct {
	conn    clickhouse.Conn
	svc     *TempoService
	name    string
	cluster string
}

// openEverySpanStore migrates a database, on every shard of the
// chtest.ClusterEnv cluster when cluster is set.
func openEverySpanStore(t *testing.T, cluster bool) *everySpanStore {
	t.Helper()
	opts := &clickhouse.Options{Addr: []string{os.Getenv(chtest.AddrEnv)}}
	s := &everySpanStore{}
	mode := maintenance.CLUST_MODE_SINGLE
	if cluster {
		s.conn, s.name, s.cluster = chtest.OpenCluster(t)
		mode |= maintenance.CLUST_MODE_DISTRIBUTED
	} else {
		s.conn, s.name = chtest.Open(t)
	}
	if err := maintenance.Update(s.conn, s.name, s.cluster, mode, 7, "", "", false, logger.Logger); err != nil {
		t.Fatal(err)
	}
	distconfig.Init()
	opts.Auth.Database = s.name
	var opened []*sqlx.DB
	open := func() *sqlx.DB {
		d := sqlx.NewDb(clickhouse.OpenDB(opts), "clickhouse")
		opened = append(opened, d)
		return d
	}
	t.Cleanup(func() {
		for _, d := range opened {
			_ = d.Close()
		}
	})
	session := &dsn.StableSqlxDBWrapper{DB: open(), GetDB: open, Name: s.name}
	s.svc = &TempoService{ServiceData: model.ServiceData{Session: zoneRegistry{&model.DataDatabasesMap{
		Config: &config.ClokiBaseDataBase{Name: s.name, ClusterName: s.cluster}, Session: session,
	}}}}
	return s
}

func (s *everySpanStore) exec(t *testing.T, query string) {
	t.Helper()
	if err := s.conn.Exec(context.Background(), query); err != nil {
		t.Fatalf("%v\n%s", err, query)
	}
}

// everySpanRow is a seeded span: trace, id, parent (0 for a root) and
// attributes "k" = "1" for each k in attrs.
type everySpanRow struct {
	trace, id, parent int
	attrs             []string
}

// everySpanStart is the start of the i-th seeded span: one per second
// from metricsStart.
func everySpanStart(i int) int64 {
	return metricsStart.Add(time.Duration(i) * time.Second).UnixNano()
}

// seed inserts spans, with name "s<id>" and duration id ms, and their
// nested-set rows. On a cluster the spans go through the Distributed tables
// with an empty oid, so a trace's spans, attribute and nested-set rows sit on
// one shard.
func (s *everySpanStore) seed(t *testing.T, spans []everySpanRow) {
	t.Helper()
	var rows []string
	for i, sp := range spans {
		parent := ""
		if sp.parent != 0 {
			parent = fmt.Sprintf("%016x", sp.parent)
		}
		tags := []string{fmt.Sprintf("('name', 's%d')", sp.id)}
		for _, a := range sp.attrs {
			tags = append(tags, fmt.Sprintf("('%s', '1')", a))
		}
		rows = append(rows, fmt.Sprintf("('%032x', '%016x', '%s', 's%d', %d, %d, [%s])",
			sp.trace, sp.id, parent, sp.id, everySpanStart(i), sp.id*1000000, strings.Join(tags, ", ")))
	}
	const cols = "(trace_id, span_id, parent_id, name, timestamp_ns, duration_ns, tags)"
	nestedSet := "tempo_traces_nested_set_dist"
	if s.cluster == "" {
		nestedSet = "tempo_traces_nested_set"
	}
	s.exec(t, "INSERT INTO "+nestedSet+" (trace_id, span_id, date, left, right, parent, version) VALUES "+
		strings.Join(nestedSetRows(spans), ", "))
	if s.cluster == "" {
		s.exec(t, "INSERT INTO traces_input "+cols+" VALUES "+strings.Join(rows, ", "))
		return
	}
	s.exec(t, "CREATE TABLE IF NOT EXISTS seed_input AS traces_input ENGINE = Memory")
	s.exec(t, "TRUNCATE TABLE seed_input")
	s.exec(t, "INSERT INTO seed_input "+cols+" VALUES "+strings.Join(rows, ", "))
	s.exec(t, `INSERT INTO tempo_traces_dist (oid, trace_id, span_id, parent_id, name, timestamp_ns, duration_ns)
		SELECT '', unhex(trace_id)::FixedString(16), unhex(span_id)::FixedString(8), unhex(parent_id), name,
		       timestamp_ns, duration_ns
		FROM seed_input`)
	s.exec(t, `INSERT INTO tempo_traces_attrs_gin_dist (oid, date, key, val, trace_id, span_id, timestamp_ns, duration)
		SELECT '', toDate(intDiv(timestamp_ns, 1000000000)), tags.1, tags.2, unhex(trace_id)::FixedString(16),
		       unhex(span_id)::FixedString(8), timestamp_ns, duration_ns
		FROM seed_input ARRAY JOIN tags`)
	for _, table := range []string{"tempo_traces_dist", "tempo_traces_attrs_gin_dist", nestedSet} {
		s.exec(t, "SYSTEM FLUSH DISTRIBUTED "+table)
	}
	var perTrace, shards uint64
	if err := s.conn.QueryRow(context.Background(), `SELECT max(c), uniqExact(shard) FROM
		(SELECT trace_id, uniqExact(_shard_num) c, any(_shard_num) shard FROM (
			SELECT trace_id, _shard_num FROM tempo_traces_dist
			UNION ALL SELECT trace_id, _shard_num FROM tempo_traces_attrs_gin_dist
			UNION ALL SELECT trace_id, _shard_num FROM tempo_traces_nested_set_dist)
		GROUP BY trace_id)`).Scan(&perTrace, &shards); err != nil {
		t.Fatal(err)
	}
	if perTrace != 1 || shards < 2 {
		t.Fatalf("traces on %d shards with up to %d shards per trace, want 2 and 1", shards, perTrace)
	}
}

// nestedSetRows number each trace of spans depth first, a span once: left and
// right bound its subtree, and parent is its parent's left, -1 for a root and 0
// under a missing parent.
func nestedSetRows(spans []everySpanRow) []string {
	type key struct{ trace, id int }
	seen := map[key]bool{}
	children := map[key][]int{}
	var traces []int
	for _, sp := range spans {
		if seen[key{sp.trace, sp.id}] {
			continue
		}
		if !slices.Contains(traces, sp.trace) {
			traces = append(traces, sp.trace)
		}
		seen[key{sp.trace, sp.id}] = true
	}
	for _, sp := range spans {
		k := key{sp.trace, sp.parent}
		if sp.parent != 0 && !seen[k] {
			k = key{sp.trace, -1}
		}
		if !slices.Contains(children[k], sp.id) {
			children[k] = append(children[k], sp.id)
		}
	}
	var rows []string
	for _, trace := range traces {
		n := 0
		var visit func(id, parent int)
		visit = func(id, parent int) {
			n++
			left := n
			i := len(rows)
			rows = append(rows, "")
			for _, c := range children[key{trace, id}] {
				visit(c, left)
			}
			n++
			rows[i] = fmt.Sprintf("(unhex('%032x'), unhex('%016x'), '%s', %d, %d, %d, 1)",
				trace, id, metricsStart.Format(time.DateOnly), left, n, parent)
		}
		for _, id := range children[key{trace, 0}] {
			visit(id, -1)
		}
		for _, id := range children[key{trace, -1}] {
			visit(id, 0)
		}
	}
	return rows
}

// everySpanTraces are trees, a tree with a dangling subtree, a rootless trace,
// siblings, chains under missing parents and one-sided traces.
func everySpanTraces() []everySpanRow {
	var spans []everySpanRow
	// 10: a tree of 7 spans.
	for i := 1; i <= 7; i++ {
		sp := everySpanRow{trace: 10, id: i, parent: i / 2}
		switch i {
		case 1, 3:
			sp.attrs = []string{"a"}
		case 6:
			sp.attrs = []string{"a", "b"}
		case 2, 7:
			sp.attrs = []string{"b"}
		}
		spans = append(spans, sp)
	}
	spans = append(spans,
		// 16: a root and a subtree under a missing parent.
		everySpanRow{16, 1, 0, []string{"a"}}, everySpanRow{16, 2, 1, []string{"b"}},
		everySpanRow{16, 3, 99, []string{"a"}}, everySpanRow{16, 4, 3, []string{"b"}},
		everySpanRow{16, 5, 4, []string{"b"}},
		// 12: no root.
		everySpanRow{12, 1, 77, []string{"a"}}, everySpanRow{12, 2, 1, []string{"b"}},
		// 18: siblings.
		everySpanRow{18, 1, 0, nil}, everySpanRow{18, 2, 1, []string{"a"}},
		everySpanRow{18, 3, 1, []string{"b"}}, everySpanRow{18, 4, 1, []string{"b"}},
		everySpanRow{18, 5, 2, []string{"b"}})
	// 33: a root with children, and a chain of 8 under a missing parent.
	spans = append(spans, everySpanChain(33, 8, 99)...)
	spans = append(spans,
		everySpanRow{33, 20, 0, []string{"a"}}, everySpanRow{33, 21, 20, []string{"b"}},
		everySpanRow{33, 22, 20, []string{"a"}}, everySpanRow{33, 23, 20, []string{"b"}})
	// 34: a rooted chain of 9 and a span under a missing parent.
	spans = append(spans, everySpanChain(34, 9, 0)...)
	spans = append(spans, everySpanRow{34, 20, 98, []string{"a"}})
	return append(spans,
		// 41: only b spans, one under a missing parent.
		everySpanRow{41, 1, 0, []string{"b"}}, everySpanRow{41, 2, 1, []string{"b"}},
		everySpanRow{41, 3, 99, []string{"b"}}, everySpanRow{41, 4, 3, []string{"b"}},
		// 42: only a spans.
		everySpanRow{42, 1, 0, []string{"a"}}, everySpanRow{42, 2, 1, []string{"a"}},
		everySpanRow{42, 3, 1, nil})
}

// everySpanChain is a chain of n spans under top (0 for a root): an a span on
// top, a b span at the bottom.
func everySpanChain(trace, n, top int) []everySpanRow {
	var res []everySpanRow
	for i := 1; i <= n; i++ {
		sp := everySpanRow{trace: trace, id: i, parent: i - 1}
		if i == 1 {
			sp.parent = top
		}
		switch i {
		case 1:
			sp.attrs = []string{"a"}
		case n:
			sp.attrs = []string{"b"}
		}
		res = append(res, sp)
	}
	return res
}

// everySpanRequest is the request of query over the seeded spans in 30 s steps.
func everySpanRequest(query string) *model.MetricsQueryRequest {
	return &model.MetricsQueryRequest{
		Query: query,
		From:  metricsStart.Add(-30 * time.Second),
		To:    metricsStart.Add(90 * time.Second),
		Step:  30 * time.Second,
	}
}

// everySpanLabels is labels in JSON.
func everySpanLabels(t *testing.T, labels []model.MetricsKeyValue) string {
	t.Helper()
	js, err := json.Marshal(labels)
	if err != nil {
		t.Fatal(err)
	}
	return string(js)
}

// rangeResult runs query on the range endpoint at step: a sorted line per
// series with its labels, samples and exemplar count, or the error.
func (s *everySpanStore) rangeResult(t *testing.T, query string, step time.Duration) []string {
	t.Helper()
	req := everySpanRequest(query)
	req.Step = step
	res, err := s.svc.MetricsQueryRange(context.Background(), req)
	if err != nil {
		return []string{"error: " + err.Error()}
	}
	lines := []string{}
	for _, series := range res.Series {
		var samples []string
		for _, p := range series.Samples {
			samples = append(samples, fmt.Sprintf("%s=%v", p.TimestampMs, p.Value))
		}
		lines = append(lines, fmt.Sprintf("%s %s exemplars=%d",
			everySpanLabels(t, series.Labels), strings.Join(samples, ","), len(series.Exemplars)))
	}
	sort.Strings(lines)
	return lines
}

// instantResult runs query on the instant endpoint: a sorted line per series
// with its labels and value, or the error.
func (s *everySpanStore) instantResult(t *testing.T, query string) []string {
	t.Helper()
	res, err := s.svc.MetricsQueryInstant(context.Background(), everySpanRequest(query))
	if err != nil {
		return []string{"error: " + err.Error()}
	}
	lines := []string{}
	for _, series := range res.Series {
		lines = append(lines, fmt.Sprintf("%s %v", everySpanLabels(t, series.Labels), series.Value))
	}
	sort.Strings(lines)
	return lines
}

// requireSamples checks got against want, within float rounding.
func requireSamples(t *testing.T, name string, got, want map[string]float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: %v, want %v", name, got, want)
		return
	}
	for k, v := range want {
		if math.Abs(got[k]-v) > 1e-9 {
			t.Errorf("%s %s: %v, want %v", name, k, got[k], v)
		}
	}
}

// gatedQueries need no whole trace, each paired with a query of the same spans
// that does: a trace filter every spanset passes. Lone `{}` copies are not
// seeded. A structural pipeline is an ids read both ways, as a control.
var gatedQueries = []struct{ pipeline, fn string }{
	{`{}`, `rate()`},
	{`{}`, `count_over_time() by (name)`},
	{`{}`, `count_over_time() by (span.a)`},
	{`{}`, `avg_over_time(duration)`},
	{`{}`, `sum_over_time(duration) by (span.a)`},
	{`{}`, `min_over_time(duration)`},
	{`{}`, `max_over_time(duration) by (name)`},
	{`{}`, `quantile_over_time(duration, 0.5)`},
	{`{}`, `histogram_over_time(duration)`},
	{`{} | select(.b)`, `count_over_time()`},
	{`{.a = "1"}`, `count_over_time()`},
	{`{.a = "1"}`, `rate() by (name)`},
	{`{.a = "1"}`, `count_over_time() by (span.b)`},
	{`{.a = "1"}`, `quantile_over_time(duration, 0.9)`},
	{`{.a = "1"}`, `histogram_over_time(duration)`},
	{`{.a = "1"} | {.b = "1"}`, `rate()`},
	{`{.a = "1"} | select(.b)`, `rate()`},
	{`select(.b) | {.a = "1"}`, `rate()`},
	{`{duration > 5ms}`, `rate()`},
	{`{duration * 2 > 5ms}`, `count_over_time() by (name)`},
	{`{.c = "1"}`, `rate()`},
	{`{}`, `compare({.b = "1"})`},
	{`{.a = "1"}`, `compare({.b = "1"})`},
	{`{.a = "1"}`, `compare({})`},
	{`{duration > 5ms}`, `compare({.a = "1"})`},
	{`{}`, `count_over_time() by (nestedSetLeft)`},
	{`{.b = "1"}`, `max_over_time(nestedSetRight) by (nestedSetParent, name)`},
	{`{nestedSetParent < 0}`, `rate()`},
	{`{nestedSetLeft > 2}`, `count_over_time() by (name)`},
	{`{nestedSetParent < 0 && .a = "1"}`, `count_over_time()`},
	{`{nestedSetParent < 0 && .a = "1"}`, `avg_over_time(nestedSetRight)`},
	{`{nestedSetParent < 0 && nestedSetLeft > 0 && .a = "1"}`, `rate()`},
	{`{nestedSetParent < 0 || .a = "1"}`, `count_over_time() by (name)`},
	{`{nestedSetParent < 0 && duration > 1ms && .a = "1"}`, `rate()`},
	{`{nestedSetRight - nestedSetLeft = 1 && .a = "1"}`, `rate()`},
	{`{nestedSetParent < 0} | select(.b)`, `rate()`},
	{`{.b = "1"}`, `avg_over_time(nestedSetRight) by (nestedSetLeft)`},
	{`{nestedSetLeft > 2}`, `avg_over_time(nestedSetRight)`},
	{`{.a = "1"} >> {.b = "1"}`, `avg_over_time(nestedSetRight) by (nestedSetLeft)`},
	{`{nestedSetParent < 0}`, `compare({.a = "1"})`},
	{`{nestedSetParent < 0 && .a = "1"}`, `compare({.b = "1"})`},
	{`{}`, `compare({nestedSetParent < 0})`},
	{`{}`, `compare({nestedSetParent < 0 && .a = "1"})`},
	{`{.a = "1"} >> {.b = "1"}`, `compare({nestedSetLeft > 2})`},
}

// gatedNoMatch lists the gatedQueries pipelines that match no seeded span;
// their range result is empty.
var gatedNoMatch = map[string]bool{`{.c = "1"}`: true}

// Each gated read returns what the ids statement over the same spans returns,
// on the range endpoint (exemplar counts included) and the instant one.
func testGatedReadMatchesTheIdsStatement(t *testing.T, cluster bool) {
	s := openEverySpanStore(t, cluster)
	s.seed(t, everySpanTraces())
	for _, q := range gatedQueries {
		gated := q.pipeline + " | " + q.fn
		ids := q.pipeline + " | count() > 0 | " + q.fn
		for _, step := range []time.Duration{30 * time.Second, time.Second} {
			got, want := s.rangeResult(t, gated, step), s.rangeResult(t, ids, step)
			if resultFailed(t, "range "+step.String(), gated, got, ids, want) {
				continue
			}
			if (len(want) == 0) != gatedNoMatch[q.pipeline] {
				t.Errorf("range %s at %v: the ids statement returns %d rows", ids, step, len(want))
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("range %s at %v:\n%s\nwant (%s):\n%s", gated, step,
					strings.Join(got, "\n"), ids, strings.Join(want, "\n"))
			}
		}
		if strings.HasPrefix(q.fn, "histogram") {
			continue
		}
		got, want := s.instantResult(t, gated), s.instantResult(t, ids)
		if resultFailed(t, "instant", gated, got, ids, want) {
			continue
		}
		if len(want) == 0 {
			t.Errorf("instant %s: the ids statement returns no rows", ids)
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("instant %s:\n%s\nwant (%s):\n%s", gated, strings.Join(got, "\n"), ids, strings.Join(want, "\n"))
		}
	}
}

// resultFailed reports an error from either statement and returns whether one failed.
func resultFailed(t *testing.T, kind, gated string, got []string, ids string, want []string) bool {
	t.Helper()
	failed := false
	for _, r := range []struct {
		query string
		lines []string
	}{{gated, got}, {ids, want}} {
		if len(r.lines) > 0 && strings.HasPrefix(r.lines[0], "error: ") {
			t.Errorf("%s %s: %s", kind, r.query, r.lines[0])
			failed = true
		}
	}
	return failed
}

// nameTotals sums query's range samples per span name, over the series whose
// __meta_type is metaType ("" for a series without one).
func (s *everySpanStore) nameTotals(t *testing.T, query, metaType string) map[string]float64 {
	t.Helper()
	res, err := s.svc.MetricsQueryRange(context.Background(), everySpanRequest(query))
	if err != nil {
		t.Fatal(err)
	}
	totals := map[string]float64{}
	for _, series := range res.Series {
		var name, meta string
		for _, l := range series.Labels {
			switch l.Key {
			case "name":
				name = l.Value.StringValue
			case "__meta_type":
				meta = l.Value.StringValue
			}
		}
		if name == "" || meta != metaType {
			continue
		}
		for _, p := range series.Samples {
			totals[name] += p.Value
		}
	}
	return totals
}

// compare()'s selection counts per name the spans the ids statement finds for
// the baseline and the selection together, keyless and keyed selections alike.
// A top-N above the seeded names keeps every value.
func testCompareSelectionMatchesTheIdsStatement(t *testing.T, cluster bool) {
	s := openEverySpanStore(t, cluster)
	s.seed(t, everySpanTraces())
	for _, tc := range []struct{ baseline, selection, both string }{
		{`{.a = "1"}`, `duration > 5ms`, `{.a = "1" && duration > 5ms}`},
		{`{.a = "1"}`, `.b = "1"`, `{.a = "1" && .b = "1"}`},
		{`{}`, `duration > 5ms`, `{duration > 5ms}`},
		{`{}`, `.b = "1"`, `{.b = "1"}`},
		{`{duration > 5ms}`, `.a = "1"`, `{duration > 5ms && .a = "1"}`},
		{`{}`, `nestedSetParent < 0`, `{nestedSetParent < 0}`},
		{`{}`, `nestedSetParent < 0 && .a = "1"`, `{nestedSetParent < 0 && .a = "1"}`},
		{`{.b = "1"}`, `nestedSetLeft > 2`, `{.b = "1" && nestedSetLeft > 2}`},
	} {
		query := tc.baseline + " | compare({" + tc.selection + "}, 100)"
		want := s.nameTotals(t, tc.both+" | count() > 0 | count_over_time() by (name)", "")
		if len(want) == 0 {
			t.Fatalf("%s: no spans to compare", tc.both)
		}
		requireSamples(t, query, s.nameTotals(t, query, "selection"), want)
	}
}

func TestGatedReadMatchesTheIdsStatement(t *testing.T) { testGatedReadMatchesTheIdsStatement(t, false) }

func TestGatedReadMatchesTheIdsStatementOnCluster(t *testing.T) {
	testGatedReadMatchesTheIdsStatement(t, true)
}

func TestCompareSelectionMatchesTheIdsStatement(t *testing.T) {
	testCompareSelectionMatchesTheIdsStatement(t, false)
}

func TestCompareSelectionMatchesTheIdsStatementOnCluster(t *testing.T) {
	testCompareSelectionMatchesTheIdsStatement(t, true)
}
