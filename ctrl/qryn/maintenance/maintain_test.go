package maintenance

import (
	"testing"

	"github.com/metrico/cloki-config/config"
	"github.com/metrico/qryn/v5/shared/metricretention"
)

func TestRotationTakesTheMetricLifetimesFromTheDatabase(t *testing.T) {
	t.Setenv("GIGAPIPE_METRICS_RAW_DAYS", "99")
	t.Setenv("METRICS_15S_TTL_DAYS", "9")
	db := &config.ClokiBaseDataBase{TTLDays: 10, MetricsRawDays: 14, MetricsHourDays: 200}
	if want := (metricretention.Tiers{RawDays: 14, HourDays: 200}); tierLifetimes(db) != want {
		t.Errorf("tierLifetimes = %+v, want %+v", tierLifetimes(db), want)
	}
	if got := rollupTTLDays(db); got != 9 {
		t.Errorf("rollupTTLDays = %d, want 9", got)
	}
}

func TestEachDatabaseRotatesByItsOwnSettings(t *testing.T) {
	for _, c := range []struct {
		db   config.ClokiBaseDataBase
		want metricretention.Tiers
	}{
		{config.ClokiBaseDataBase{TTLDays: 5}, metricretention.Tiers{RawDays: 30, HourDays: 90}},
		{config.ClokiBaseDataBase{TTLDays: 90, MetricsRawDays: 120}, metricretention.Tiers{RawDays: 120, HourDays: 120}},
	} {
		if got := tierLifetimes(&c.db); got != c.want {
			t.Errorf("%+v: tierLifetimes = %+v, want %+v", c.db, got, c.want)
		}
		if got := rollupTTLDays(&c.db); got != c.db.TTLDays {
			t.Errorf("%+v: rollupTTLDays = %d, want %d", c.db, got, c.db.TTLDays)
		}
	}
}
