package config

import (
	"testing"

	clconfig "github.com/metrico/cloki-config"
	base "github.com/metrico/cloki-config/config"
)

func TestPatternLimits(t *testing.T) {
	defer func(c *clconfig.ClokiConfig) { Cloki = c }(Cloki)
	Cloki = nil
	if l, q := PatternLimits(); l != 16 || q != 64 {
		t.Errorf("nil config: got %d %d", l, q)
	}
	for _, tc := range []struct{ line, queue, wantLine, wantQueue int }{
		{100, 8, 100, 8},
		{0, 0, 0, 64},
		{-1, -1, 16, 64},
	} {
		Cloki = &clconfig.ClokiConfig{Setting: &base.ClokiBaseSettingServer{}}
		Cloki.Setting.DRILLDOWN_SETTINGS.LogPatternsMaxLineKB = tc.line
		Cloki.Setting.DRILLDOWN_SETTINGS.LogPatternsQueueMB = tc.queue
		if l, q := PatternLimits(); l != tc.wantLine || q != tc.wantQueue {
			t.Errorf("%d %d: got %d %d", tc.line, tc.queue, l, q)
		}
	}
}
