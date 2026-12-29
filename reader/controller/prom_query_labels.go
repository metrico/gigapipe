package controller

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-faster/jx"
	readermodel "github.com/metrico/qryn/v5/reader/model"
	"github.com/metrico/qryn/v5/reader/service"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
)

// PromQueryLabelsController serves the Prometheus label, series, metadata and exemplar
// endpoints from the metric series index.
type PromQueryLabelsController struct {
	Controller
	MetricLabelsService *service.MetricLabelsService
}

const truncatedWarning = "results truncated due to limit"

var promParser = parser.NewParser(parser.Options{})

func (p *PromQueryLabelsController) PromLabels(w http.ResponseWriter, r *http.Request) {
	defer tamePanic(w, r)
	ctx, err := RunPreRequestPlugins(r)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	q, err := indexQuery(r)
	if err != nil {
		PromError(400, err.Error(), w)
		return
	}
	names, truncated, err := p.MetricLabelsService.LabelNames(ctx, q)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	promRespond(w, jsonStrings(names), truncated)
}

func (p *PromQueryLabelsController) LabelValues(w http.ResponseWriter, r *http.Request) {
	defer tamePanic(w, r)
	ctx, err := RunPreRequestPlugins(r)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	name := r.PathValue("name")
	if strings.HasPrefix(name, "U__") {
		name = model.UnescapeName(name, model.ValueEncodingEscaping)
	}
	if !model.UTF8Validation.IsValidLabelName(name) {
		PromError(400, fmt.Sprintf("invalid label name: %q", name), w)
		return
	}
	q, err := indexQuery(r)
	if err != nil {
		PromError(400, err.Error(), w)
		return
	}
	values, truncated, err := p.MetricLabelsService.LabelValues(ctx, name, q)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	promRespond(w, jsonStrings(values), truncated)
}

func (p *PromQueryLabelsController) Series(w http.ResponseWriter, r *http.Request) {
	defer tamePanic(w, r)
	ctx, err := RunPreRequestPlugins(r)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	q, err := indexQuery(r)
	if err != nil {
		PromError(400, err.Error(), w)
		return
	}
	if len(q.Selectors) == 0 {
		PromError(400, "no match[] parameter provided", w)
		return
	}
	series, truncated, err := p.MetricLabelsService.Series(ctx, q)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	promRespond(w, jsonLabelSets(series), truncated)
}

// Metadata answers with one entry per family; limit counts families and limit_per_metric is
// accepted with no effect.
func (p *PromQueryLabelsController) Metadata(w http.ResponseWriter, r *http.Request) {
	defer tamePanic(w, r)
	ctx, err := RunPreRequestPlugins(r)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	if err := r.ParseForm(); err != nil {
		PromError(400, err.Error(), w)
		return
	}
	limit := -1
	if s := r.Form.Get("limit"); s != "" {
		if limit, err = strconv.Atoi(s); err != nil {
			PromError(400, "limit must be a number", w)
			return
		}
	}
	if s := r.Form.Get("limit_per_metric"); s != "" {
		if _, err := strconv.Atoi(s); err != nil {
			PromError(400, "limit_per_metric must be a number", w)
			return
		}
	}
	res, err := p.MetricLabelsService.Metadata(ctx, r.Form.Get("metric"), limit)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	promRespond(w, jsonMetadata(res), false)
}

// QueryExemplars answers with the exemplars in [start, end] of the series the query's
// selectors pick.
func (p *PromQueryLabelsController) QueryExemplars(w http.ResponseWriter, r *http.Request) {
	defer tamePanic(w, r)
	ctx, err := RunPreRequestPlugins(r)
	if err != nil {
		PromError(500, err.Error(), w)
		return
	}
	q, err := exemplarQuery(r)
	if err != nil {
		PromError(400, err.Error(), w)
		return
	}
	var res []readermodel.ExemplarSeries
	if len(q.Selectors) > 0 {
		if res, err = p.MetricLabelsService.Exemplars(ctx, q); err != nil {
			PromError(500, err.Error(), w)
			return
		}
	}
	promRespond(w, jsonExemplars(res), false)
}

// exemplarQuery reads the query, start and end parameters of /api/v1/query_exemplars.
func exemplarQuery(r *http.Request) (readermodel.MetricIndexQuery, error) {
	var q readermodel.MetricIndexQuery
	if err := r.ParseForm(); err != nil {
		return q, err
	}
	var err error
	if q.StartMs, err = optionalTimeMs(r.Form.Get("start"), "start"); err != nil {
		return q, err
	}
	if q.EndMs, err = optionalTimeMs(r.Form.Get("end"), "end"); err != nil {
		return q, err
	}
	if q.StartMs != nil && q.EndMs != nil && *q.EndMs < *q.StartMs {
		return q, errors.New("end timestamp must not be before start timestamp")
	}
	expr, err := promParser.ParseExpr(r.Form.Get("query"))
	if err != nil {
		return q, err
	}
	q.Selectors = parser.ExtractSelectors(expr)
	return q, nil
}

// jsonExemplars writes Prometheus's exemplar data: values as strings, timestamps as seconds
// with a millisecond fraction.
func jsonExemplars(res []readermodel.ExemplarSeries) func(e *jx.Encoder) {
	return func(e *jx.Encoder) {
		e.Arr(func(e *jx.Encoder) {
			for _, s := range res {
				e.Obj(func(e *jx.Encoder) {
					e.Field("seriesLabels", jsonLabels(s.SeriesLabels))
					e.Field("exemplars", func(e *jx.Encoder) {
						e.Arr(func(e *jx.Encoder) {
							for _, x := range s.Exemplars {
								e.Obj(func(e *jx.Encoder) {
									e.Field("labels", jsonLabels(x.Labels))
									e.FieldStart("value")
									e.Str(formatPromFloat(x.Value))
									e.FieldStart("timestamp")
									e.Raw([]byte(formatPromTimestamp(x.TimestampMs)))
								})
							}
						})
					})
				})
			}
		})
	}
}

// formatPromFloat formats a sample value as Prometheus's API does.
func formatPromFloat(f float64) string {
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	return strconv.FormatFloat(f, format, -1, 64)
}

// formatPromTimestamp formats unix milliseconds as seconds with a millisecond fraction.
func formatPromTimestamp(ms int64) string {
	sign := ""
	if ms < 0 {
		sign, ms = "-", -ms
	}
	if ms%1000 == 0 {
		return fmt.Sprintf("%s%d", sign, ms/1000)
	}
	return fmt.Sprintf("%s%d.%03d", sign, ms/1000, ms%1000)
}

func jsonStrings(v []string) func(e *jx.Encoder) {
	return func(e *jx.Encoder) {
		e.Arr(func(e *jx.Encoder) {
			for _, s := range v {
				e.Str(s)
			}
		})
	}
}

// jsonLabels writes a label set as an object with sorted keys.
func jsonLabels(l map[string]string) func(e *jx.Encoder) {
	return func(e *jx.Encoder) {
		e.Obj(func(e *jx.Encoder) {
			for _, k := range slices.Sorted(maps.Keys(l)) {
				e.FieldStart(k)
				e.Str(l[k])
			}
		})
	}
}

func jsonLabelSets(v []map[string]string) func(e *jx.Encoder) {
	return func(e *jx.Encoder) {
		e.Arr(func(e *jx.Encoder) {
			for _, l := range v {
				jsonLabels(l)(e)
			}
		})
	}
}

func jsonMetadata(v map[string][]readermodel.MetricMetadata) func(e *jx.Encoder) {
	return func(e *jx.Encoder) {
		e.Obj(func(e *jx.Encoder) {
			for _, name := range slices.Sorted(maps.Keys(v)) {
				e.Field(name, func(e *jx.Encoder) {
					e.Arr(func(e *jx.Encoder) {
						for _, m := range v[name] {
							e.Obj(func(e *jx.Encoder) {
								e.Field("type", func(e *jx.Encoder) { e.Str(m.Type) })
								e.Field("help", func(e *jx.Encoder) { e.Str(m.Help) })
								e.Field("unit", func(e *jx.Encoder) { e.Str(m.Unit) })
							})
						}
					})
				})
			}
		})
	}
}

// promRespond writes data in Prometheus's success envelope, with the truncation warning
// when truncated.
func promRespond(w http.ResponseWriter, data func(e *jx.Encoder), truncated bool) {
	var e jx.Encoder
	e.Obj(func(e *jx.Encoder) {
		e.Field("status", func(e *jx.Encoder) { e.Str("success") })
		e.Field("data", data)
		if truncated {
			e.Field("warnings", jsonStrings([]string{truncatedWarning}))
		}
	})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(200)
	w.Write(e.Bytes())
}

// indexQuery reads the match[], start, end and limit parameters of a label endpoint.
func indexQuery(r *http.Request) (readermodel.MetricIndexQuery, error) {
	var q readermodel.MetricIndexQuery
	if err := r.ParseForm(); err != nil {
		return q, err
	}
	var err error
	if q.Limit, err = parseLimit(r.Form.Get("limit")); err != nil {
		return q, err
	}
	if q.StartMs, err = optionalTimeMs(r.Form.Get("start"), "start"); err != nil {
		return q, err
	}
	if q.EndMs, err = optionalTimeMs(r.Form.Get("end"), "end"); err != nil {
		return q, err
	}
	q.Selectors, err = parseMatchers(r.Form["match[]"])
	return q, err
}

// parseMatchers parses match[] selectors; each needs a matcher that rejects the empty string.
func parseMatchers(matches []string) ([][]*labels.Matcher, error) {
	var res [][]*labels.Matcher
	for _, m := range matches {
		sel, err := promParser.ParseMetricSelector(m)
		if err != nil {
			return nil, err
		}
		if !hasNonEmptyMatcher(sel) {
			return nil, errors.New("match[] must contain at least one non-empty matcher")
		}
		res = append(res, sel)
	}
	return res, nil
}

func hasNonEmptyMatcher(sel []*labels.Matcher) bool {
	for _, m := range sel {
		if !m.Matches("") {
			return true
		}
	}
	return false
}

// parseLimit reads a non-negative limit; 0 or absent is no limit.
func parseLimit(s string) (int, error) {
	if s == "" {
		return 0, nil
	}
	limit, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("invalid parameter %q: %w", "limit", err)
	}
	if limit < 0 {
		return 0, fmt.Errorf("invalid parameter %q: limit must be non-negative", "limit")
	}
	return limit, nil
}

// Prometheus's formatted MinTime and MaxTime, which clients send for an open bound.
const (
	promMinTime = "-292273086-05-16T16:47:06Z"
	promMaxTime = "292277025-08-18T07:12:54.999999999Z"
)

// optionalTimeMs parses a time with ParseTimeSecOrRFC into unix milliseconds; an empty value
// or Prometheus's MinTime or MaxTime is nil.
func optionalTimeMs(s string, name string) (*int64, error) {
	if s == "" || s == promMinTime || s == promMaxTime {
		return nil, nil
	}
	t, err := ParseTimeSecOrRFC(s, time.Time{})
	if err != nil {
		return nil, fmt.Errorf("invalid parameter %q: invalid time value for '%s': cannot parse %q to a valid timestamp",
			name, name, s)
	}
	ms := t.UnixMilli()
	return &ms, nil
}
