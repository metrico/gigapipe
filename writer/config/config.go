package config

import (
	clconfig "github.com/metrico/cloki-config"
)

var NAME_APPLICATION = "cloki-writer"
var Cloki *clconfig.ClokiConfig

const (
	DefaultPatternsMaxLineKB = 16
	DefaultPatternsQueueMB   = 64
)

// PatternLimits returns the pattern line limit and queue size in KB and MB.
// A negative line limit or a queue size below 1 falls back to its default.
func PatternLimits() (maxLineKB, queueMB int) {
	maxLineKB, queueMB = -1, 0
	if Cloki != nil {
		maxLineKB = Cloki.Setting.DRILLDOWN_SETTINGS.LogPatternsMaxLineKB
		queueMB = Cloki.Setting.DRILLDOWN_SETTINGS.LogPatternsQueueMB
	}
	if maxLineKB < 0 {
		maxLineKB = DefaultPatternsMaxLineKB
	}
	if queueMB <= 0 {
		queueMB = DefaultPatternsQueueMB
	}
	return maxLineKB, queueMB
}
