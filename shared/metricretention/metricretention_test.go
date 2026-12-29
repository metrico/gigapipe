package metricretention

import (
	"strings"
	"testing"
)

func collect(warnings *[]string) func(string) {
	return func(w string) { *warnings = append(*warnings, w) }
}

func TestUnsetTiersTakeThirtyAndNinetyDays(t *testing.T) {
	var warnings []string
	got := Resolve(0, 0, collect(&warnings))
	if want := (Tiers{RawDays: 30, HourDays: 90}); got != want || len(warnings) != 0 {
		t.Errorf("Resolve(0, 0) = %+v, %q, want %+v and no warnings", got, warnings, want)
	}
}

func TestSetTiersKeepTheirLifetimes(t *testing.T) {
	if got, want := Resolve(3, 14, nil), (Tiers{RawDays: 3, HourDays: 14}); got != want {
		t.Errorf("Resolve(3, 14) = %+v, want %+v", got, want)
	}
}

func TestAnUnsetHourTierFollowsALongerRawTierUp(t *testing.T) {
	for raw, want := range map[int]Tiers{
		60:   {RawDays: 60, HourDays: 90},
		3650: {RawDays: 3650, HourDays: 3650},
	} {
		if got := Resolve(raw, 0, nil); got != want {
			t.Errorf("Resolve(%d, 0) = %+v, want %+v", raw, got, want)
		}
	}
}

func TestAnHourTierShorterThanRawWarnsAndTakesRawsLifetime(t *testing.T) {
	var warnings []string
	got := Resolve(40, 30, collect(&warnings))
	if want := (Tiers{RawDays: 40, HourDays: 40}); got != want {
		t.Errorf("Resolve(40, 30) = %+v, want %+v", got, want)
	}
	want := "metrics_1h_days (30) is shorter than metrics_raw_days (40); using 40"
	if len(warnings) != 1 || warnings[0] != want {
		t.Errorf("warnings = %q, want [%q]", warnings, want)
	}
}

func TestEqualTierLifetimesAreAccepted(t *testing.T) {
	var warnings []string
	if got := Resolve(7, 7, collect(&warnings)); got != (Tiers{7, 7}) || len(warnings) != 0 {
		t.Errorf("Resolve(7, 7) = %+v, %q, want {7 7} and no warnings", got, warnings)
	}
}

func TestEnvDaysReadsAPositiveWholeNumber(t *testing.T) {
	var warnings []string
	if got := EnvDays(func(string) string { return "12" }, "GIGAPIPE_METRICS_RAW_DAYS", collect(&warnings)); got != 12 || len(warnings) != 0 {
		t.Errorf("EnvDays = %d, %q, want 12 and no warnings", got, warnings)
	}
	if got := EnvDays(func(string) string { return "" }, "GIGAPIPE_METRICS_RAW_DAYS", collect(&warnings)); got != 0 || len(warnings) != 0 {
		t.Errorf("EnvDays(empty) = %d, %q, want 0 and no warnings", got, warnings)
	}
}

func TestEnvDaysWarnsAboutAnInvalidValue(t *testing.T) {
	for _, v := range []string{"0", "-1", "1.5", "off"} {
		var warnings []string
		got := EnvDays(func(string) string { return v }, "GIGAPIPE_METRICS_1H_DAYS", collect(&warnings))
		want := `GIGAPIPE_METRICS_1H_DAYS: invalid value "` + v + `"`
		if got != 0 || len(warnings) != 1 || !strings.HasPrefix(warnings[0], want) {
			t.Errorf("EnvDays(%q) = %d, %q, want 0 and one warning starting %q", v, got, warnings, want)
		}
	}
}

func TestRollupDaysTakesMetrics15sTTLDaysElseTheDatabaseTTL(t *testing.T) {
	getenv := func(v string) func(string) string {
		return func(name string) string {
			if name == "METRICS_15S_TTL_DAYS" {
				return v
			}
			return ""
		}
	}
	if got := RollupDays(getenv("9"), 7); got != 9 {
		t.Errorf("RollupDays = %d, want 9", got)
	}
	if got := RollupDays(getenv(""), 7); got != 7 {
		t.Errorf("RollupDays unset = %d, want 7", got)
	}
	if got := RollupDays(getenv("off"), 7); got != 7 {
		t.Errorf("RollupDays invalid = %d, want 7", got)
	}
}
