package metricretention

import (
	"strings"
	"testing"
)

func env(vars map[string]string) func(string) string {
	return func(name string) string { return vars[name] }
}

func collect(warnings *[]string) func(string) {
	return func(w string) { *warnings = append(*warnings, w) }
}

// tiersFrom reads the settings from vars and resolves them for a database of samplesDays.
func tiersFrom(samplesDays int, vars map[string]string) (Tiers, []string) {
	var warnings []string
	s := FromEnv(env(vars), collect(&warnings))
	return s.Tiers(samplesDays, collect(&warnings)), warnings
}

func TestRetentionTiersDefaultToSamplesDaysThirtyAndNinety(t *testing.T) {
	got, _ := tiersFrom(10, nil)
	want := Tiers{RawDays: 10, FiveMinuteDays: 30, HourDays: 90}
	if got != want {
		t.Errorf("Tiers = %+v, want %+v", got, want)
	}
}

func TestRetentionTiersReadTheirDaySettings(t *testing.T) {
	got, _ := tiersFrom(7, map[string]string{
		"GIGAPIPE_METRICS_RAW_DAYS": "3",
		"GIGAPIPE_METRICS_5M_DAYS":  "14",
		"GIGAPIPE_METRICS_1H_DAYS":  "90",
	})
	want := Tiers{RawDays: 3, FiveMinuteDays: 14, HourDays: 90}
	if got != want {
		t.Errorf("Tiers = %+v, want %+v", got, want)
	}
}

func TestACoarserTierShorterThanAFinerOneTakesTheFinerLifetime(t *testing.T) {
	for name, c := range map[string]struct {
		vars map[string]string
		want Tiers
	}{
		"5m shorter than raw":          {map[string]string{"GIGAPIPE_METRICS_RAW_DAYS": "40", "GIGAPIPE_METRICS_5M_DAYS": "30"}, Tiers{40, 40, 90}},
		"5m shorter than SAMPLES_DAYS": {map[string]string{"GIGAPIPE_METRICS_5M_DAYS": "5"}, Tiers{7, 7, 90}},
		"1h shorter than 5m":           {map[string]string{"GIGAPIPE_METRICS_5M_DAYS": "400", "GIGAPIPE_METRICS_1H_DAYS": "365"}, Tiers{7, 400, 400}},
	} {
		t.Run(name, func(t *testing.T) {
			got, warnings := tiersFrom(7, c.vars)
			if got != c.want {
				t.Errorf("Tiers = %+v, want %+v", got, c.want)
			}
			if len(warnings) != 1 {
				t.Errorf("warnings = %q, want one", warnings)
			}
		})
	}
}

func TestEqualTierLifetimesAreAccepted(t *testing.T) {
	got, warnings := tiersFrom(7, map[string]string{"GIGAPIPE_METRICS_5M_DAYS": "7", "GIGAPIPE_METRICS_1H_DAYS": "7"})
	want := Tiers{RawDays: 7, FiveMinuteDays: 7, HourDays: 7}
	if got != want || len(warnings) != 0 {
		t.Errorf("Tiers = %+v, %q, want %+v and no warnings", got, warnings, want)
	}
}

func TestAnInvalidTierSettingWarnsAndTakesTheDefault(t *testing.T) {
	for _, name := range []string{"GIGAPIPE_METRICS_RAW_DAYS", "GIGAPIPE_METRICS_5M_DAYS", "GIGAPIPE_METRICS_1H_DAYS"} {
		for _, v := range []string{"0", "-1", "1.5", "off"} {
			t.Run(name+"="+v, func(t *testing.T) {
				got, warnings := tiersFrom(7, map[string]string{name: v})
				if want := (Tiers{7, 30, 90}); got != want {
					t.Errorf("Tiers = %+v, want %+v", got, want)
				}
				if len(warnings) != 1 || !strings.Contains(warnings[0], `"`+v+`"`) {
					t.Errorf("warnings = %q, want one naming %q", warnings, v)
				}
			})
		}
	}
}

func TestUnsetCoarserTiersFollowALongerFinerTierUp(t *testing.T) {
	for samplesDays, want := range map[int]Tiers{
		3650: {RawDays: 3650, FiveMinuteDays: 3650, HourDays: 3650},
		60:   {RawDays: 60, FiveMinuteDays: 60, HourDays: 90},
	} {
		got, _ := tiersFrom(samplesDays, nil)
		if got != want {
			t.Errorf("SAMPLES_DAYS=%d: Tiers = %+v, want %+v", samplesDays, got, want)
		}
	}
}

func TestAnUnsetHourTierFollowsASetFiveMinuteTierUp(t *testing.T) {
	got, _ := tiersFrom(7, map[string]string{"GIGAPIPE_METRICS_5M_DAYS": "400"})
	want := Tiers{RawDays: 7, FiveMinuteDays: 400, HourDays: 400}
	if got != want {
		t.Errorf("Tiers = %+v, want %+v", got, want)
	}
}

func TestADatabaseWithoutTTLDaysTakesTheSamplesDaysDefault(t *testing.T) {
	got, _ := tiersFrom(0, nil)
	want := Tiers{RawDays: 7, FiveMinuteDays: 30, HourDays: 90}
	if got != want {
		t.Errorf("Tiers = %+v, want %+v", got, want)
	}
}

func TestEachDatabaseResolvesTheSharedSettingsAgainstItsOwnTTL(t *testing.T) {
	s := FromEnv(env(map[string]string{"GIGAPIPE_METRICS_1H_DAYS": "400"}), nil)
	for samplesDays, want := range map[int]Tiers{
		3:  {RawDays: 3, FiveMinuteDays: 30, HourDays: 400},
		60: {RawDays: 60, FiveMinuteDays: 60, HourDays: 400},
	} {
		if got := s.Tiers(samplesDays, nil); got != want {
			t.Errorf("Tiers(%d) = %+v, want %+v", samplesDays, got, want)
		}
	}
}

func TestSettingsCarryTheReadTierAndTheRollupLifetime(t *testing.T) {
	s := FromEnv(env(map[string]string{"GIGAPIPE_METRICS_READ_TIER": "5m", "METRICS_15S_TTL_DAYS": "9"}), nil)
	if s.ReadTier != "5m" || s.Rollup(7) != 9 {
		t.Errorf("ReadTier = %q, Rollup(7) = %d, want 5m and 9", s.ReadTier, s.Rollup(7))
	}
	if unset := (Settings{}); unset.Rollup(7) != 7 {
		t.Errorf("Rollup(7) without METRICS_15S_TTL_DAYS = %d, want the database's 7", unset.Rollup(7))
	}
}

func TestAnInvalidRollupLifetimeWarnsAndTakesTheDatabaseTTL(t *testing.T) {
	for _, v := range []string{"0", "-1", "1.5", "off"} {
		var warnings []string
		s := FromEnv(env(map[string]string{"METRICS_15S_TTL_DAYS": v}), collect(&warnings))
		if s.Rollup(7) != 7 || len(warnings) != 1 {
			t.Errorf("METRICS_15S_TTL_DAYS=%s: Rollup(7) = %d, warnings %q, want 7 and one warning", v, s.Rollup(7), warnings)
		}
	}
}

func TestWarningsNameTheGigapipeSettings(t *testing.T) {
	for want, vars := range map[string]map[string]string{
		`GIGAPIPE_METRICS_1H_DAYS: invalid value "off"`:                   {"GIGAPIPE_METRICS_1H_DAYS": "off"},
		`METRICS_15S_TTL_DAYS: invalid value "off"`:                       {"METRICS_15S_TTL_DAYS": "off"},
		"GIGAPIPE_METRICS_5M_DAYS (20) is shorter than the raw tier (30)": {"GIGAPIPE_METRICS_5M_DAYS": "20"},
		"GIGAPIPE_METRICS_1H_DAYS (40) is shorter than GIGAPIPE_METRICS_5M_DAYS (50)": {
			"GIGAPIPE_METRICS_5M_DAYS": "50", "GIGAPIPE_METRICS_1H_DAYS": "40"},
	} {
		if _, warnings := tiersFrom(30, vars); len(warnings) != 1 || !strings.HasPrefix(warnings[0], want) {
			t.Errorf("warnings = %q, want one starting %q", warnings, want)
		}
	}
}
