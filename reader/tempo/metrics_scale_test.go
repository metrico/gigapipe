package tempo

import (
	"strings"
	"testing"

	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

func testSpans() *sql.With {
	return sql.NewWith(sql.NewSelect().
		Select(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")).
		From(sql.NewRawObject("result")), "metrics_spans")
}

func mustCompare(t *testing.T, req *CompareRequest) sql.ISelect {
	t.Helper()
	q, err := BuildCompareQuery(req)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// Volume functions scale by Scale; values that don't depend on volume don't.
func TestMetricsScale(t *testing.T) {
	for _, tc := range []struct {
		fn, attr string
		// plain renders at Scale 1, range and instant at Scale 4.
		plain, instantPlain, scaledRange, scaledInstant string
	}{
		{fn: "rate",
			plain:         "toFloat64(count(*)) / 1.000000",
			instantPlain:  "toFloat64(count(*)) / 10.000000",
			scaledRange:   "toFloat64(count(*)) / 0.25",
			scaledInstant: "toFloat64(count(*)) / 2.5"},
		{fn: "count_over_time",
			plain:       "count(*)",
			scaledRange: "(count(*)) * 4"},
		{fn: "sum_over_time", attr: "duration",
			plain:       "sum(main.duration_ns) / 1e9",
			scaledRange: "(sum(main.duration_ns) / 1e9) * 4"},
		{fn: "avg_over_time", attr: "duration", plain: "avg(main.duration_ns) / 1e9"},
		{fn: "min_over_time", attr: "duration", plain: "min(main.duration_ns) / 1e9"},
		{fn: "max_over_time", attr: "duration", plain: "max(main.duration_ns) / 1e9"},
		{fn: "quantile_over_time", attr: "duration", plain: "arrayMap(x -> x / 1e9, quantiles(0.9)(main.duration_ns))"},
	} {
		t.Run(tc.fn, func(t *testing.T) {
			if tc.instantPlain == "" {
				tc.instantPlain = tc.plain
			}
			if tc.scaledRange == "" {
				tc.scaledRange = tc.plain
			}
			if tc.scaledInstant == "" {
				tc.scaledInstant = tc.scaledRange
			}
			req := func(scale float64) *MetricsRequest {
				return &MetricsRequest{Spans: testSpans(), Fn: tc.fn, Attr: tc.attr, Quantiles: []float64{0.9},
					FromNS: 10e9, ToNS: 20e9, StepNS: 1e9, AttrsTable: "attrs", Scale: scale}
			}
			rangeSQL := func(scale float64) string {
				q, _, err := BuildMetricsRangeQuery(req(scale))
				if err != nil {
					t.Fatal(err)
				}
				return render(t, q)
			}
			instantSQL := func(scale float64) string {
				q, _, err := BuildMetricsInstantQuery(req(scale))
				if err != nil {
					t.Fatal(err)
				}
				return render(t, q)
			}
			for _, q := range []struct {
				build         func(float64) string
				plain, scaled string
			}{
				{rangeSQL, tc.plain, tc.scaledRange},
				{instantSQL, tc.instantPlain, tc.scaledInstant},
			} {
				res := q.build(1)
				if !strings.Contains(res, q.plain+" as value") {
					t.Errorf("scale 1 misses %q:\n%s", q.plain, res)
				}
				if zero := q.build(0); zero != res {
					t.Errorf("an unset Scale differs from Scale 1:\n%s\n%s", zero, res)
				}
				if res = q.build(4); !strings.Contains(res, q.scaled+" as value") {
					t.Errorf("scale 4 misses %q:\n%s", q.scaled, res)
				}
			}
		})
	}
}

// rate's divisor keeps its digits when the scale folds it below %f's precision.
func TestRateFoldsATinyDivisor(t *testing.T) {
	q, _, err := BuildMetricsRangeQuery(&MetricsRequest{Spans: testSpans(), Fn: "rate",
		FromNS: 10e9, ToNS: 20e9, StepNS: 1e6, AttrsTable: "attrs", Scale: 1e4})
	if err != nil {
		t.Fatal(err)
	}
	if res := render(t, q); !strings.Contains(res, "toFloat64(count(*)) / 1e-07 as value") {
		t.Errorf("divisor lost its digits:\n%s", res)
	}
}

func TestExemplarsAreNotScaled(t *testing.T) {
	req := func(fn, attr string, scale float64) *MetricsRequest {
		return &MetricsRequest{Spans: testSpans(), Fn: fn, Attr: attr,
			FromNS: 10e9, ToNS: 20e9, StepNS: 1e9, AttrsTable: "attrs", Scale: scale}
	}
	generic := func(scale float64) string {
		q, _, err := BuildGenericExemplarsQuery(req("rate", "", scale))
		if err != nil {
			t.Fatal(err)
		}
		return render(t, q)
	}
	histogram := func(scale float64) string {
		q, err := BuildHistogramExemplarsQuery(req("histogram_over_time", "duration", scale))
		if err != nil {
			t.Fatal(err)
		}
		return render(t, q)
	}
	if generic(4) != generic(1) {
		t.Errorf("generic exemplars change with Scale:\n%s", generic(4))
	}
	if histogram(4) != histogram(1) {
		t.Errorf("histogram exemplars change with Scale:\n%s", histogram(4))
	}
}

// The histogram scales its heights and leaves its bounds alone.
func TestHistogramScalesHeights(t *testing.T) {
	req := func(scale float64) *MetricsRequest {
		return &MetricsRequest{Spans: testSpans(), Fn: "histogram_over_time", Attr: "duration",
			FromNS: 10e9, ToNS: 20e9, StepNS: 1e9, AttrsTable: "attrs", Scale: scale}
	}
	build := func(scale float64) string {
		q, err := BuildHistogramRangeQuery(req(scale))
		if err != nil {
			t.Fatal(err)
		}
		return render(t, q)
	}
	plain := build(1)
	if !strings.Contains(plain, "count(*) as cnt") {
		t.Errorf("scale 1 height:\n%s", plain)
	}
	if build(0) != plain {
		t.Errorf("an unset Scale differs from Scale 1:\n%s", build(0))
	}
	scaled := build(4)
	if !strings.Contains(scaled, "(count(*)) * 4 as cnt") {
		t.Errorf("height is not scaled:\n%s", scaled)
	}
	if strings.ReplaceAll(scaled, "(count(*)) * 4 as cnt", "count(*) as cnt") != plain {
		t.Errorf("scale touches more than the height:\n%s\n%s", scaled, plain)
	}

	generic := func(scale float64) string {
		q, _, err := BuildMetricsRangeQuery(req(scale))
		if err != nil {
			t.Fatal(err)
		}
		return render(t, q)
	}
	if res := generic(1); !strings.Contains(res, "histogram(20)(main.duration_ns) as value") {
		t.Errorf("scale 1 tuple histogram:\n%s", res)
	}
	want := "arrayMap(b -> (b.1, b.2, b.3 * 4), histogram(20)(main.duration_ns)) as value"
	if res := generic(4); !strings.Contains(res, want) {
		t.Errorf("tuple histogram misses %q:\n%s", want, res)
	}
}

// compare() scales both counts where they are counted, so top-N and final
// order read the scaled aliases unchanged.
func TestCompareScalesBothCounts(t *testing.T) {
	spans := sql.NewWith(sql.NewSelect().Select(sql.NewRawObject("trace_id")).From(sql.NewRawObject("b")), "baseline_spans")
	req := func(scale float64) *CompareRequest {
		return &CompareRequest{Baseline: spans, FromNS: 100e9, ToNS: 200e9,
			BaselineFromNS: 50e9, BaselineToNS: 150e9, AttrsTable: "attrs", TopN: 3, Scale: scale}
	}
	const (
		sel    = "countIf(sel.trace_id != '') as selection_count"
		base   = "countIf(sel.trace_id = '') as baseline_count"
		rank   = "row_number() OVER (PARTITION BY attr_key ORDER BY (selection_count + baseline_count) DESC) as rn"
		order  = "ORDER BY attr_key asc , selection_count + baseline_count desc"
		scaleS = "(countIf(sel.trace_id != '')) * 4 as selection_count"
		scaleB = "(countIf(sel.trace_id = '')) * 4 as baseline_count"
	)
	plain := render(t, mustCompare(t, req(1)))
	for _, want := range []string{sel, base, rank, order} {
		if !strings.Contains(plain, want) {
			t.Errorf("scale 1 misses %q:\n%s", want, plain)
		}
	}
	if zero := render(t, mustCompare(t, req(0))); zero != plain {
		t.Errorf("an unset Scale differs from Scale 1:\n%s", zero)
	}
	scaled := render(t, mustCompare(t, req(4)))
	for _, want := range []string{scaleS, scaleB, rank, order} {
		if !strings.Contains(scaled, want) {
			t.Errorf("scale 4 misses %q:\n%s", want, scaled)
		}
	}
	unscaled := strings.NewReplacer(scaleS, sel, scaleB, base).Replace(scaled)
	if unscaled != plain {
		t.Errorf("scale touches more than the counts:\n%s\n%s", scaled, plain)
	}
}
