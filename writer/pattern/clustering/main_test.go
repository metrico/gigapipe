package clustering

import (
	"os"
	"testing"

	clconfig "github.com/metrico/cloki-config"
	"github.com/metrico/qryn/v5/writer/config"
)

func TestMain(m *testing.M) {
	config.Cloki = clconfig.New(clconfig.CLOKI_WRITER, nil, "", "")
	config.Cloki.Setting.DRILLDOWN_SETTINGS.LogPatternsSimilarity = 0.7
	os.Exit(m.Run())
}
