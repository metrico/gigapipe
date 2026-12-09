package traceql_transpiler

import (
	"context"
	"database/sql"
	"slices"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/traceql/traceql_transpiler/clickhouse_transpiler"
	"github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// autocompleteRequestProcessor reads the tags or values plan selects.
type autocompleteRequestProcessor struct {
	plan *clickhouse_transpiler.AutocompletePlan
}

func (a *autocompleteRequestProcessor) Process(ctx *shared.PlannerContext) (chan []string, error) {
	var res suggestions
	if err := res.read(ctx, a.plan); err != nil {
		return nil, err
	}
	return sendSuggestions(res.fitting(ctx.AutocompleteMaxBytes)), nil
}

// complexAutocompleteRequestProcessor reads plan one complexity portion of
// traces at a time, each a trace_id range, and merges the portions' suggestions.
type complexAutocompleteRequestProcessor struct {
	plan *clickhouse_transpiler.AutocompletePlan
}

func (c *complexAutocompleteRequestProcessor) Process(ctx *shared.PlannerContext,
	portions int64) (chan []string, error) {
	var res suggestions
	for i := range portions {
		portionCtx := *ctx
		portionCtx.RandomFilter = shared.RandomFilter{Max: int(portions), I: int(i), TraceIDRanges: true}
		if err := res.read(&portionCtx, c.plan); err != nil {
			return nil, err
		}
	}
	return sendSuggestions(res.fitting(ctx.AutocompleteMaxBytes)), nil
}

// suggestions are distinct tag names or values in order. They may end with the
// first one past the byte cap.
type suggestions []string

// read merges the suggestions plan selects into s, up to ctx.Limit and the
// first one past ctx.AutocompleteMaxBytes.
func (s *suggestions) read(ctx *shared.PlannerContext, plan *clickhouse_transpiler.AutocompletePlan) error {
	values, err := readSuggestions(ctx, plan)
	if err != nil {
		return err
	}
	merged := append(*s, values...)
	slices.Sort(merged)
	merged = slices.Compact(merged)
	if ctx.Limit > 0 && int64(len(merged)) > ctx.Limit {
		merged = merged[:ctx.Limit]
	}
	if n, past := fit(merged, ctx.AutocompleteMaxBytes); past {
		merged = merged[:n+1]
	}
	// s holds only the text of the values it keeps.
	*s = slices.Clone(merged)
	return nil
}

// fitting returns the suggestions within maxBytes of text.
func (s suggestions) fitting(maxBytes int) []string {
	n, _ := fit(s, maxBytes)
	return s[:n]
}

// fit counts the leading values within maxBytes of text, or all when it is 0,
// and reports whether a value past it follows.
func fit(values []string, maxBytes int) (n int, past bool) {
	bytes := 0
	for i, v := range values {
		bytes += len(v)
		if maxBytes > 0 && bytes > maxBytes {
			return i, true
		}
	}
	return len(values), false
}

// readSuggestions runs plan's ids, if any, then its data over them, cancelled at
// the first row past ctx.AutocompleteMaxBytes. No ids read nothing.
func readSuggestions(ctx *shared.PlannerContext, plan *clickhouse_transpiler.AutocompletePlan) ([]string, error) {
	if plan.Ids != nil {
		ids, err := clickhouse_transpiler.ReadIds(ctx, *plan.Ids, scanIds)
		if err != nil {
			return nil, err
		}
		if ids.Block().Rows() == 0 {
			return nil, nil
		}
		ctx = clickhouse_transpiler.WithIds(ctx, ids)
	}
	req, err := plan.Data.Process(ctx)
	if err != nil {
		return nil, err
	}
	strReq, err := req.String(sql_select.DefaultCtx())
	if err != nil {
		return nil, err
	}
	queryCtx, cancel := context.WithCancel(ctx.Ctx)
	defer cancel()
	rows, err := ctx.CHDb.QueryCtx(queryCtx, strReq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var res []string
	bytes := 0
	for rows.Next() {
		if ctx.AutocompleteMaxBytes > 0 && bytes >= ctx.AutocompleteMaxBytes {
			// Close reads the rest of the result unless the query is cancelled.
			cancel()
			return res, nil
		}
		var s string
		if err := rows.Scan(&s); err != nil {
			cancel()
			return nil, err
		}
		res = append(res, s)
		bytes += len(s)
	}
	return res, rows.Err()
}

// scanIds reads a row of trace_id and span_id[].
func scanIds(rows *sql.Rows) (traceId string, spanIds []string, err error) {
	err = rows.Scan(&traceId, &spanIds)
	return traceId, spanIds, err
}

func sendSuggestions(res []string) chan []string {
	ch := make(chan []string, 1)
	ch <- res
	close(ch)
	return ch
}
