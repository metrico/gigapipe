//go:build integration

package integration

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/writer/utils/proto/prompb"

	"github.com/metrico/qryn/v5/shared/metricfp"
)

// namelessFingerprint is the unprefixed fingerprint of {it_fp_nameless="pinned"}.
const namelessFingerprint = "2753397192277808560"

// Every stored metric series carries the name prefix, a nameless series keeps
// its plain fingerprint, and the exported SQL agrees with the Go helper.
func TestMetricFingerprintNamePrefix(t *testing.T) {
	waitReady(t)
	run := strconv.FormatInt(time.Now().UnixNano(), 10)
	name := "it_fp_prefix_" + run
	now := time.Now().UnixMilli()
	remoteWrite(t,
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "run", Value: run}},
			Samples: []*prompb.Sample{{Value: 1, Timestamp: now}}},
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "__name__", Value: name}, {Name: "pod", Value: "b"}, {Name: "run", Value: run}},
			Samples: []*prompb.Sample{{Value: 2, Timestamp: now}}},
		&prompb.TimeSeries{Labels: []*prompb.Label{{Name: "it_fp_nameless", Value: "pinned"}},
			Samples: []*prompb.Sample{{Value: 3, Timestamp: now}}},
	)
	eventually(t, fmt.Sprintf("SELECT count() FROM %s WHERE fingerprint IN (SELECT fingerprint FROM %s WHERE name = '%s')",
		table("metric_samples"), table("metric_series"), name), "2")

	eventually(t, fmt.Sprintf("SELECT count() FROM %s WHERE name = '%s' AND bitShiftRight(fingerprint, 52) != bitShiftRight(cityHash64(name), 52)",
		table("metric_series"), name), "0")

	// The nameless series is stored with no name and its unprefixed fingerprint.
	eventually(t, fmt.Sprintf("SELECT count() > 0 FROM %s WHERE name = '' AND labels['it_fp_nameless'] = 'pinned'"+
		" AND fingerprint = %s", table("metric_series"), namelessFingerprint), "1")

	for _, c := range []struct {
		name string
		fp   uint64
	}{{"up", 12345678901234567890}, {"http_requests_total", 3735928559}, {"", 42}, {name, ^uint64(0)}} {
		got := clickhouseQuery(t, "SELECT "+metricfp.SQL(sqlString(c.name), fmt.Sprintf("toUInt64(%d)", c.fp)))
		if want := strconv.FormatUint(metricfp.Prefix(c.name, c.fp), 10); got != want {
			t.Errorf("SQL(%q, %d) = %s, Prefix = %s", c.name, c.fp, got, want)
		}
	}
}
