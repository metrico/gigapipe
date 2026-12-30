package metricread

import "testing"

func TestFanOut(t *testing.T) {
	for _, c := range []struct {
		step, rng, want int64
		sub             bool
	}{
		{15000, 3600000, 240, false},
		{30000, 3600000, 120, false},
		{60000, 3600000, 60, true},
		{60000, 3615000, 61, false},
		{300000, 3600000, 12, false},
		{15000, 135000, 9, false},
		{0, 300000, 1, false},
	} {
		p := Pushdown{Grid: Grid{StartMs: 0, EndMs: 21600000, StepMs: c.step}, Func: "rate", RangeMs: c.rng}
		if got := FanOut(p); got != c.want || SubBucketed(p) != c.sub {
			t.Errorf("step %d range %d: FanOut %d SubBucketed %v, want %d %v", c.step, c.rng, got, SubBucketed(p), c.want, c.sub)
		}
	}
}
