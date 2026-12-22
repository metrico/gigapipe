// Package metricretention reads the lifetimes of the metric retention tiers.
package metricretention

import (
	"fmt"
	"strconv"
	"sync"
)

// Tiers holds the lifetime in days of each metric retention tier.
type Tiers struct {
	RawDays        int
	FiveMinuteDays int
	HourDays       int
}

// Settings are the metric retention settings every database shares. A zero day count
// leaves its lifetime at the default, which depends on the database's TTL.
type Settings struct {
	RawDays        int
	FiveMinuteDays int
	HourDays       int
	// RollupDays is the lifetime of the metrics_15s log rollup.
	RollupDays int
	// ReadTier forces every PromQL query onto one tier: raw, 5m or 1h; empty when unset.
	ReadTier string
}

// defaultSamplesDays is the TTL of a database without ttl_days, SAMPLES_DAYS' default.
const defaultSamplesDays = 7

// FromEnv reads the settings through getenv. A value that is not a positive whole number
// is reported through warn and left at its default.
func FromEnv(getenv func(string) string, warn func(string)) Settings {
	s := Settings{ReadTier: getenv("GIGAPIPE_METRICS_READ_TIER")}
	for _, d := range []struct {
		name string
		dst  *int
	}{
		{"GIGAPIPE_METRICS_RAW_DAYS", &s.RawDays},
		{"GIGAPIPE_METRICS_5M_DAYS", &s.FiveMinuteDays},
		{"GIGAPIPE_METRICS_1H_DAYS", &s.HourDays},
		{"METRICS_15S_TTL_DAYS", &s.RollupDays},
	} {
		v := getenv(d.name)
		if v == "" {
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			report(warn, fmt.Sprintf("%s: invalid value %q, want a positive number of days; using the default",
				d.name, v))
			continue
		}
		*d.dst = n
	}
	return s
}

// Tiers resolves tier lifetimes for a database with TTL samplesDays: raw defaults to samplesDays,
// an unset coarser tier to the longer of its default and the finer tier's lifetime.
// A coarser tier set shorter than a finer one is reported through warn and takes the finer lifetime.
func (s Settings) Tiers(samplesDays int, warn func(string)) Tiers {
	if samplesDays <= 0 {
		samplesDays = defaultSamplesDays
	}
	t := Tiers{RawDays: orDefault(s.RawDays, samplesDays)}
	t.FiveMinuteDays = orDefault(s.FiveMinuteDays, max(30, t.RawDays))
	if t.FiveMinuteDays < t.RawDays {
		report(warn, fmt.Sprintf("GIGAPIPE_METRICS_5M_DAYS (%d) is shorter than the raw tier (%d); using %d",
			t.FiveMinuteDays, t.RawDays, t.RawDays))
		t.FiveMinuteDays = t.RawDays
	}
	t.HourDays = orDefault(s.HourDays, max(90, t.FiveMinuteDays))
	if t.HourDays < t.FiveMinuteDays {
		report(warn, fmt.Sprintf("GIGAPIPE_METRICS_1H_DAYS (%d) is shorter than GIGAPIPE_METRICS_5M_DAYS (%d); using %d",
			t.HourDays, t.FiveMinuteDays, t.FiveMinuteDays))
		t.HourDays = t.FiveMinuteDays
	}
	return t
}

func report(warn func(string), msg string) {
	if warn != nil {
		warn(msg)
	}
}

// Rollup is the metrics_15s lifetime of a database whose TTL is samplesDays.
func (s Settings) Rollup(samplesDays int) int {
	return orDefault(s.RollupDays, samplesDays)
}

func orDefault(days, def int) int {
	if days == 0 {
		return def
	}
	return days
}

var (
	mtx        sync.RWMutex
	configured Settings
)

// Configure sets the settings start-up read from the environment.
func Configure(s Settings) {
	mtx.Lock()
	defer mtx.Unlock()
	configured = s
}

// Configured returns the settings set by Configure; zero before it is called.
func Configured() Settings {
	mtx.RLock()
	defer mtx.RUnlock()
	return configured
}
