// Package metriccolumn defines the per-sample aggregates the metric tiers store and the raw
// read computes, over the columns timestamp, value, prev_value and the predicates below.
//
// Tier columns are frozen once released: the views are rendered from this code into the
// append-only migration, so a change needs a new migration statement.
package metriccolumn

import "strings"

// StaleOf is whether v is a stale marker. Aggregates read stale (StaleOf("value"))
// and paired (the predecessor is in the same bucket or window), which each reader defines.
func StaleOf(v string) string {
	return "reinterpretAsUInt64(" + v + ") = 0x7ff0000000000002"
}

const (
	isReset      = "paired AND value < prev_value"
	isChange     = "paired AND value != prev_value AND NOT (isNaN(value) AND isNaN(prev_value))"
	isLiveNumber = "NOT stale AND NOT isNaN(value)"
)

// Column is one aggregate: Raw over raw samples ("" if tier-only), State as a tier stores it ("" if none),
// Partial per bucket when it differs from Raw or Raw is ""; ReadsPrev marks columns reading prev_value or prev.
type Column struct {
	Name      string
	Raw       string
	State     string
	Partial   string
	ReadsPrev bool
}

// Bucket is the column's value over one bucket of raw samples, as a tier reduces it.
func (c Column) Bucket() string {
	if c.Partial != "" {
		return c.Partial
	}
	return c.Raw
}

// Columns lists every aggregate, tier ones in tier table order. min and max are (timestamp, value);
// an epoch timestamp means no number. Readers take sum_plain when the Kahan sum is not finite.
var Columns = []Column{
	{Name: "first", Raw: "(minIf(timestamp, NOT stale), argMinIf(value, timestamp, NOT stale))",
		State: "minIfState((timestamp, value), NOT stale)"},
	{Name: "last", Raw: "(maxIf(timestamp, NOT stale), argMaxIf(value, timestamp, NOT stale))",
		State: "maxIfState((timestamp, value), NOT stale)"},
	{Name: "count", Raw: "countIf(NOT stale)", State: "countIf(NOT stale)"},
	{Name: "sum", Raw: "if(isFinite(sumIf(value, NOT stale)), sumKahanIf(value, NOT stale), sumIf(value, NOT stale))",
		State: "sumKahanIfState(value, NOT stale)", Partial: "sumKahanIfState(value, NOT stale)"},
	{Name: "sum_plain", State: "sumIf(value, NOT stale)", Partial: "sumIf(value, NOT stale)"},
	{Name: "var", Raw: "varPopStableIf(value, NOT stale)", State: "varPopStableIfState(value, NOT stale)",
		Partial: "varPopStableIfState(value, NOT stale)"},
	{Name: "min", Raw: "(argMinIf(timestamp, value, " + isLiveNumber + "), ifNull(minIfOrNull(value, " + isLiveNumber + "), nan))",
		State: "argMinIfState((timestamp, value), value, " + isLiveNumber + ")"},
	{Name: "max", Raw: "(argMaxIf(timestamp, value, " + isLiveNumber + "), ifNull(maxIfOrNull(value, " + isLiveNumber + "), nan))",
		State: "argMaxIfState((timestamp, value), value, " + isLiveNumber + ")"},
	{Name: "resets", Raw: "countIf(" + isReset + ")", State: "countIf(" + isReset + ")", ReadsPrev: true},
	{Name: "reset_drop", Raw: "sumIf(prev_value, " + isReset + ")", State: "sumIf(prev_value, " + isReset + ")", ReadsPrev: true},
	{Name: "changes", Raw: "countIf(" + isChange + ")", State: "countIf(" + isChange + ")", ReadsPrev: true},
	{Name: "stale_at", Raw: "maxIf(timestamp, stale)", State: "maxIf(timestamp, stale)"},
	{Name: "penult", Raw: "argMaxIf(prev, timestamp, NOT stale)", ReadsPrev: true},
}

// Named is the column called name; it panics on an unknown name.
func Named(name string) Column {
	for _, c := range Columns {
		if c.Name == name {
			return c
		}
	}
	panic("metriccolumn: unknown column " + name)
}

// TierNames lists the columns a tier stores, comma-separated.
func TierNames() string {
	return tierList(func(c Column) string { return c.Name }, ", ")
}

// TierSelect lists each tier column as "State AS name", joined by sep.
func TierSelect(sep string) string {
	return tierList(func(c Column) string { return c.State + " AS " + c.Name }, sep)
}

func tierList(item func(Column) string, sep string) string {
	var res []string
	for _, c := range Columns {
		if c.State != "" {
			res = append(res, item(c))
		}
	}
	return strings.Join(res, sep)
}
