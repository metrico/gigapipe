package metricread

import (
	"testing"
	"time"

	"github.com/metrico/qryn/v5/shared/metricretention"
)

func TestSelectTier(t *testing.T) {
	now := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	lifetimes := metricretention.Tiers{RawDays: 7, HourDays: 365}
	day := int64(24 * time.Hour / time.Millisecond)
	rawEdge := now.UnixMilli() - 7*day
	for _, tc := range []struct {
		name       string
		earliestMs int64
		want       Tier
	}{
		{"two days back", now.UnixMilli() - 2*day, RawTier},
		{"on raw's lifetime boundary", rawEdge, RawTier},
		{"1ms past raw's lifetime", rawEdge - 1, Tier1h},
		{"past the 1h tier", now.UnixMilli() - 400*day, Tier1h},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := SelectTier(tc.earliestMs, lifetimes, now); got != tc.want {
				t.Errorf("got %s, want %s", got.Name, tc.want.Name)
			}
		})
	}
}

func TestTierNamedKnowsRawAnd1hOnly(t *testing.T) {
	for name, want := range map[string]bool{"raw": true, "1h": true, "15s": false, "hourly": false, "": false} {
		if _, ok := TierNamed(name); ok != want {
			t.Errorf("TierNamed(%q) ok = %v, want %v", name, ok, want)
		}
	}
}
