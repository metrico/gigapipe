package traceql_transpiler

import (
	"slices"
	"testing"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	"github.com/metrico/qryn/v5/reader/traceql/traceql_transpiler/clickhouse_transpiler"
)

func parse(t *testing.T, query string) *traceql_ir.Query {
	t.Helper()
	if query == "" {
		return nil
	}
	q, err := traceql_ir.Parse(query)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// Queries that select every span read every key or value in range, without a complexity estimate.
func TestAutocompleteWithoutSelectorReadsEveryKeyAndValue(t *testing.T) {
	for _, query := range []string{``, `{}`, `({})`} {
		tags, err := PlanTagsV2(parse(t, query))
		if err != nil {
			t.Fatal(err)
		}
		p, ok := tags.(*autocompleteRequestProcessor)
		if !ok {
			t.Fatalf("tags v2 of %q is %T", query, tags)
		}
		if _, ok := p.main.(*clickhouse_transpiler.AllTagsRequestPlanner); !ok {
			t.Errorf("tags v2 of %q reads %T", query, p.main)
		}

		values, err := PlanValuesV2(parse(t, query), "k")
		if err != nil {
			t.Fatal(err)
		}
		p, ok = values.(*autocompleteRequestProcessor)
		if !ok {
			t.Fatalf("values v2 of %q is %T", query, values)
		}
		if v, ok := p.main.(*clickhouse_transpiler.AllValuesRequestPlanner); !ok || v.Key != "k" {
			t.Errorf("values v2 of %q reads %#v, want every value of k", query, p.main)
		}
	}
}

// Filtered queries read their result spans, by complexity portions when costly.
func TestAutocompleteWithSelectorEstimatesComplexity(t *testing.T) {
	for _, query := range []string{`{.a = 1}`, `{.a = 1} || {.b = 2}`, `{} >> {.b = 2}`} {
		for kind, plan := range map[string]func(*traceql_ir.Query) (shared.GenericTraceRequestProcessor[string], error){
			"tags": PlanTagsV2,
			"values": func(q *traceql_ir.Query) (shared.GenericTraceRequestProcessor[string], error) {
				return PlanValuesV2(q, "k")
			},
		} {
			res, err := plan(parse(t, query))
			if err != nil {
				t.Fatalf("%s %s: %v", kind, query, err)
			}
			e, ok := res.(*TraceQLComplexityEvaluator[string])
			if !ok {
				t.Fatalf("%s %s is %T", kind, query, res)
			}
			if _, ok := e.complexRequestProcessor.(*complexAutocompleteRequestProcessor); !ok {
				t.Errorf("%s %s: complex processor is %T", kind, query, e.complexRequestProcessor)
			}
			if _, ok := e.simpleRequestProcessor.(*autocompleteRequestProcessor); !ok {
				t.Errorf("%s %s: simple processor is %T", kind, query, e.simpleRequestProcessor)
			}
		}
	}
}

func collect(maxBytes int, values ...string) *suggestions {
	s := newSuggestions(maxBytes)
	for _, v := range values {
		if !s.add(v) {
			break
		}
	}
	return s
}

// Portions read the same values more than once; the response has each once, in order.
func TestSuggestionsAreDistinctSortedAndLimited(t *testing.T) {
	s := collect(0, "b", "d", "a", "b", "c")
	if got, want := s.sorted(0), []string{"a", "b", "c", "d"}; !slices.Equal(got, want) {
		t.Errorf("unlimited = %v, want %v", got, want)
	}
	if got, want := s.sorted(3), []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("up to 3 = %v, want %v", got, want)
	}
}

// Reading stops at the first new value that doesn't fit, as later ones are not read.
func TestSuggestionsStopAtMaxBytes(t *testing.T) {
	s := collect(7, "aaa", "bb", "aaa", "cccc", "d")
	if !s.full {
		t.Error("not full after a value past the limit")
	}
	if got, want := s.sorted(0), []string{"aaa", "bb"}; !slices.Equal(got, want) {
		t.Errorf("suggestions = %v, want %v", got, want)
	}
	if s.add("e") {
		t.Error("a full response takes more values")
	}
}

func TestSuggestionsFitExactlyMaxBytes(t *testing.T) {
	s := collect(5, "aaa", "bb")
	if s.full {
		t.Error("full at exactly the limit")
	}
	if got, want := s.sorted(0), []string{"aaa", "bb"}; !slices.Equal(got, want) {
		t.Errorf("suggestions = %v, want %v", got, want)
	}
}
