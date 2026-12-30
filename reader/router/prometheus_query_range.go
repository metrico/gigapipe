package router

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/metrico/qryn/v5/reader/config"
	controllerv1 "github.com/metrico/qryn/v5/reader/controller"
	"github.com/metrico/qryn/v5/reader/model"
	"github.com/metrico/qryn/v5/reader/promql/metricread"
	"github.com/metrico/qryn/v5/reader/promql/promql_transpiler"
	"github.com/metrico/qryn/v5/reader/service"
	"github.com/metrico/qryn/v5/reader/utils/logger"
	"github.com/prometheus/prometheus/promql"
)

// defaultSubqueryInterval is used as the resolution step for subqueries that
// omit one (e.g. `up[1h:]`). It matches Prometheus' default evaluation interval.
const defaultSubqueryInterval = time.Minute

// NewPromEngine builds the PromQL engine used to serve /api/v1/query and
// /api/v1/query_range requests.
func NewPromEngine(maxSamples int) *promql.Engine {
	slogLogger := slog.New(slog.NewJSONHandler(logger.Logger.Out, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
	return promql.NewEngine(promql.EngineOpts{
		Logger:             slogLogger,
		Reg:                nil,
		MaxSamples:         maxSamples,
		Timeout:            time.Second * 30,
		ActiveQueryTracker: nil,
		LookbackDelta:      promql_transpiler.EngineLookbackDelta,
		// A non-nil function is required: the engine calls it for subqueries
		// that omit a resolution step (e.g. `up[1h:]`). Leaving it nil panics
		// with a nil pointer dereference in getLastSubqueryInterval.
		NoStepSubqueryIntervalFn: func(int64) int64 {
			return defaultSubqueryInterval.Milliseconds()
		},
		EnableAtModifier:     true,
		EnableNegativeOffset: true,
	})
}

func RoutePrometheusQueryRange(app *http.ServeMux, dataSession model.IDBRegistry,
	stats bool,
) {
	eng := NewPromEngine(config.Cloki.Setting.SYSTEM_SETTINGS.MetricsMaxSamples)
	svc := service.CLokiQueriable{
		Session: dataSession,
		Tiers:   tierRouting(),
	}
	ctrl := &controllerv1.PromQueryRangeController{
		Controller: controllerv1.Controller{},
		Engine:     eng,
		Storage:    &svc,
		Stats:      stats,
	}
	app.HandleFunc("GET /api/v1/query_range", ctrl.QueryRange)
	app.HandleFunc("POST /api/v1/query_range", ctrl.QueryRange)
	app.HandleFunc("GET /api/v1/query", ctrl.QueryInstant)
	app.HandleFunc("POST /api/v1/query", ctrl.QueryInstant)
}

// tierRouting routes queries with the tier GIGAPIPE_METRICS_READ_TIER forces, if any.
func tierRouting() *service.TierRouting {
	if t, ok := metricread.TierNamed(os.Getenv("GIGAPIPE_METRICS_READ_TIER")); ok {
		return &service.TierRouting{Forced: &t}
	}
	return &service.TierRouting{}
}
