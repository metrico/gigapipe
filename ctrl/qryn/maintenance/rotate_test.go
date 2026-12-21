package maintenance

import (
	"reflect"
	"testing"
	"time"
)

func TestRotateJobs(t *testing.T) {
	const ts = "toDateTime(timestamp_ns / 1000000000)"
	day := 24 * time.Hour
	type want struct {
		tables  []string
		setting string
		minTTL  time.Duration
		dropTTL string
	}
	base := func(labelDays string) []want {
		return []want{
			{[]string{"samples_v3"}, "v3_samples_days", time.Minute, ts + " + toIntervalDay(7)"},
			{[]string{"time_series", "time_series_gin"}, "v3_time_series_days", day,
				"date + toIntervalDay(" + labelDays + ")"},
			{[]string{"tempo_traces"}, "v1_traces_days", time.Minute, ts + " + toIntervalDay(7)"},
			{[]string{"tempo_traces_attrs_gin", "tempo_traces_kv"}, "tempo_attrs_v1", day,
				"date + toIntervalDay(8)"},
			{[]string{"tempo_traces_nested_set"}, "tempo_nested_set_v1", day, "date + toIntervalDay(7)"},
		}
	}
	patterns := want{[]string{"patterns"}, "patterns", time.Minute,
		"toDateTime(timestamp_10m * 600) + toIntervalDay(7)"}
	var metrics []want
	for _, r := range metricRotations(testTiers) {
		metrics = append(metrics, want{r.tables, r.setting, r.minTTL, r.dropTTL})
	}
	tail := append(metrics, patterns)
	cases := []struct {
		name       string
		drop, m15s int
		m15sExists bool
		want       []want
	}{
		{"no metrics_15s", 7, 30, false, append(base("8"), tail...)},
		{"metrics_15s outlives samples", 7, 30, true, append(append(base("31"),
			want{[]string{"metrics_15s"}, "metrics_15s", time.Minute, ts + " + toIntervalDay(30)"}), tail...)},
		{"metrics_15s shorter than samples", 7, 3, true, append(append(base("8"),
			want{[]string{"metrics_15s"}, "metrics_15s", time.Minute, ts + " + toIntervalDay(3)"}), tail...)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var got []want
			for _, j := range rotateJobs(c.drop, c.m15s, c.m15sExists, testTiers) {
				got = append(got, want{j.tables, j.setting, j.minTTL, j.dropTTL})
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("got %v\nwant %v", got, c.want)
			}
		})
	}
}
