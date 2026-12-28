// Package metricretention resolves the lifetimes of the metric retention tiers.
package metricretention

import (
	"fmt"
	"strconv"
)

// Tiers holds the lifetime in days of each metric retention tier.
type Tiers struct {
	RawDays  int
	HourDays int
}

// Default lifetimes in days: raw, and the floor of the 1h default max(DefaultHourDays, raw).
const (
	DefaultRawDays  = 30
	DefaultHourDays = 90
)

// Resolve gives the tier lifetimes of a database from its metrics_raw_days and
// metrics_1h_days; zero means unset and takes the default.
// A 1h lifetime shorter than raw is reported through warn and takes raw's lifetime.
func Resolve(rawDays, hourDays int, warn func(string)) Tiers {
	t := Tiers{RawDays: orDefault(rawDays, DefaultRawDays)}
	t.HourDays = orDefault(hourDays, max(DefaultHourDays, t.RawDays))
	if t.HourDays < t.RawDays {
		report(warn, fmt.Sprintf("metrics_1h_days (%d) is shorter than metrics_raw_days (%d); using %d",
			t.HourDays, t.RawDays, t.RawDays))
		t.HourDays = t.RawDays
	}
	return t
}

// EnvDays reads the environment variable name through getenv as a day count. An unset
// value is 0; a value that is not a positive whole number is reported through warn and is 0.
func EnvDays(getenv func(string) string, name string, warn func(string)) int {
	v := getenv(name)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		report(warn, fmt.Sprintf("%s: invalid value %q, want a positive number of days; using the default", name, v))
		return 0
	}
	return n
}

// RollupDays is the metrics_15s lifetime of a database whose TTL is samplesDays:
// METRICS_15S_TTL_DAYS read through getenv, else samplesDays. An invalid value is samplesDays.
func RollupDays(getenv func(string) string, samplesDays int) int {
	return orDefault(EnvDays(getenv, "METRICS_15S_TTL_DAYS", nil), samplesDays)
}

func report(warn func(string), msg string) {
	if warn != nil {
		warn(msg)
	}
}

func orDefault(days, def int) int {
	if days == 0 {
		return def
	}
	return days
}
