package metricread

import (
	"time"

	"github.com/metrico/qryn/v5/shared/metricretention"
)

// Tier is a table PromQL reads: the raw samples, or an aggregate tier of buckets WidthMs wide.
type Tier struct {
	Name    string
	table   string
	WidthMs int64
}

var (
	RawTier = Tier{Name: "raw", table: "metric_samples"}
	Tier1h  = Tier{Name: "1h", table: "metrics_1h", WidthMs: 3600000}
)

// TierNamed returns the tier GIGAPIPE_METRICS_READ_TIER names: raw or 1h.
func TierNamed(name string) (Tier, bool) {
	for _, t := range []Tier{RawTier, Tier1h} {
		if t.Name == name {
			return t, true
		}
	}
	return Tier{}, false
}

// SelectTier picks the tier a query whose earliest read is earliestMs is served from:
// raw while raw's lifetime covers that read, else the 1h tier.
func SelectTier(earliestMs int64, lifetimes metricretention.Tiers, now time.Time) Tier {
	if earliestMs >= now.Add(-time.Duration(lifetimes.RawDays)*24*time.Hour).UnixMilli() {
		return RawTier
	}
	return Tier1h
}
