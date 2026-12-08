package clickhouse_transpiler

import (
	"testing"
)

func TestSampleThreshold(t *testing.T) {
	for f, want := range map[float64]uint64{
		0.5:             1 << 63,
		0.25:            1 << 62,
		1 - 1.0/(1<<53): 1<<64 - 1<<11,
		1.0 / (1 << 63): 2,
		1e-30:           0,
	} {
		if got := sampleThreshold(f); got != want {
			t.Errorf("sampleThreshold(%g) = %d, want %d", f, got, want)
		}
	}
}
