package traceql_transpiler

import (
	"context"
	"slices"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	"github.com/metrico/qryn/v5/reader/utils/sql_select"
)

// autocompleteRequestProcessor reads the tags or values main selects.
type autocompleteRequestProcessor struct {
	main shared.SQLRequestPlanner
}

func (a *autocompleteRequestProcessor) Process(ctx *shared.PlannerContext) (chan []string, error) {
	res := newSuggestions(ctx.AutocompleteMaxBytes)
	if err := readSuggestions(ctx, a.main, res); err != nil {
		return nil, err
	}
	return sendSuggestions(res.sorted(ctx.Limit)), nil
}

func (a *autocompleteRequestProcessor) SetMain(main shared.SQLRequestPlanner) {
	a.main = main
}

// complexAutocompleteRequestProcessor reads main one complexity portion of
// traces at a time and merges the portions' suggestions, until they fill the
// response.
type complexAutocompleteRequestProcessor struct {
	main shared.SQLRequestPlanner
}

func (c *complexAutocompleteRequestProcessor) Process(ctx *shared.PlannerContext,
	portions int64) (chan []string, error) {
	res := newSuggestions(ctx.AutocompleteMaxBytes)
	for i := range portions {
		portionCtx := *ctx
		portionCtx.RandomFilter = shared.RandomFilter{Max: int(portions), I: int(i)}
		portionCtx.CachedTraceIds = nil
		if err := readSuggestions(&portionCtx, c.main, res); err != nil {
			return nil, err
		}
		if res.full {
			break
		}
	}
	return sendSuggestions(res.sorted(ctx.Limit)), nil
}

func (c *complexAutocompleteRequestProcessor) SetMain(main shared.SQLRequestPlanner) {
	c.main = main
}

// suggestions are the distinct tag names or values read so far, within
// maxBytes of text when it is positive.
type suggestions struct {
	maxBytes int
	bytes    int
	seen     map[string]struct{}
	full     bool
}

func newSuggestions(maxBytes int) *suggestions {
	return &suggestions{maxBytes: maxBytes, seen: map[string]struct{}{}}
}

// add records s unless it is already there, and reports whether there is room
// for more: once a new suggestion doesn't fit, it and every later one is left
// out.
func (s *suggestions) add(v string) bool {
	if s.full {
		return false
	}
	if _, ok := s.seen[v]; ok {
		return true
	}
	if s.maxBytes > 0 && s.bytes+len(v) > s.maxBytes {
		s.full = true
		return false
	}
	s.seen[v] = struct{}{}
	s.bytes += len(v)
	return true
}

// sorted returns the suggestions in order, up to limit when it is positive.
func (s *suggestions) sorted(limit int64) []string {
	res := make([]string, 0, len(s.seen))
	for v := range s.seen {
		res = append(res, v)
	}
	slices.Sort(res)
	if limit > 0 && int64(len(res)) > limit {
		res = res[:limit]
	}
	return res
}

// readSuggestions runs main and adds its one string column to res. When res
// fills, it stops reading and cancels the query.
func readSuggestions(ctx *shared.PlannerContext, main shared.SQLRequestPlanner, res *suggestions) error {
	req, err := main.Process(ctx)
	if err != nil {
		return err
	}
	strReq, err := req.String(sql_select.DefaultCtx())
	if err != nil {
		return err
	}
	queryCtx, cancel := context.WithCancel(ctx.Ctx)
	defer cancel()
	rows, err := ctx.CHDb.QueryCtx(queryCtx, strReq)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return err
		}
		if !res.add(s) {
			return nil
		}
	}
	return rows.Err()
}

func sendSuggestions(res []string) chan []string {
	ch := make(chan []string, 1)
	ch <- res
	close(ch)
	return ch
}
